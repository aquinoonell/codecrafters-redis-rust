use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::{oneshot, watch};

/// Coordinates blocking commands (BLPOP, blocking XREAD) across connections.
pub struct Waiters {
    // Per list-key queue of clients blocked in BLPOP, oldest first.
    list_waiters: Mutex<HashMap<String, VecDeque<oneshot::Sender<String>>>>,
    // Bumped on every XADD; blocked XREADs re-check when it changes.
    streams: watch::Sender<u64>,
}

impl Waiters {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            list_waiters: Mutex::default(),
            streams: watch::channel(0).0,
        })
    }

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

    /// Hands `value` to the oldest client still blocked on `key`.
    /// Gives the value back if nobody is waiting.
    pub fn hand_off(&self, key: &str, mut value: String) -> Result<(), String> {
        let mut map = self.list_waiters.lock().unwrap();
        while let Some(tx) = map.get_mut(key).and_then(|q| q.pop_front()) {
            match tx.send(value) {
                Ok(()) => return Ok(()),
                Err(v) => value = v, // that client timed out; try the next
            }
        }
        Err(value)
    }

    pub fn watch_streams(&self) -> watch::Receiver<u64> {
        self.streams.subscribe()
    }

    pub fn notify_streams(&self) {
        self.streams.send_modify(|n| *n += 1);
    }
}
