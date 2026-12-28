use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::{oneshot, Notify};

/// Coordinates blocking commands (BLPOP, blocking XREAD) across connections.
/// One instance is shared (via Arc) by every connection handler.
#[derive(Default)]
pub struct Waiters {
    // Per list-key queue of clients blocked in BLPOP, oldest first.
    list_waiters: Mutex<HashMap<String, VecDeque<oneshot::Sender<String>>>>,
    // Per stream-key wake-up signal for blocking XREAD.
    stream_notify: Mutex<HashMap<String, Arc<Notify>>>,
}

impl Waiters {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Register as a BLPOP waiter for `key`. Returns a receiver that will
    /// get the popped value once another client pushes to this key and
    /// hands it directly to this waiter instead of storing it in the list.
    pub fn register_list(&self, key: &str) -> oneshot::Receiver<String> {
        let (tx, rx) = oneshot::channel();
        self.list_waiters
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_default()
            .push_back(tx);
        rx
    }

    /// Pop the oldest *still-interested* waiter for `key`, skipping any
    /// whose receiver was already dropped (e.g. it timed out). Used by
    /// RPUSH/LPUSH to hand new elements straight to a blocked client,
    /// bypassing the list entirely, so FIFO ordering across blocked
    /// clients is preserved.
    pub fn take_oldest_list_waiter(&self, key: &str) -> Option<oneshot::Sender<String>> {
        let mut map = self.list_waiters.lock().unwrap();
        let q = map.get_mut(key)?;
        let waiter = loop {
            let w = q.pop_front()?;
            if !w.is_closed() {
                break w;
            }
            // Receiver already gave up (timed out) — discard and keep looking.
        };
        if q.is_empty() {
            map.remove(key);
        }
        Some(waiter)
    }

    /// Get (or create) the wake-up signal for a stream key.
    pub fn stream_notify(&self, key: &str) -> Arc<Notify> {
        self.stream_notify
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    /// Wake every client blocked in XREAD on this stream key.
    pub fn notify_stream(&self, key: &str) {
        if let Some(n) = self.stream_notify.lock().unwrap().get(key) {
            n.notify_waiters();
        }
    }
}
