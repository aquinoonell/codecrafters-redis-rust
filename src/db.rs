use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone)]
pub struct StreamEntry {
    pub id: (u64, u64),
    pub fields: Vec<(String, String)>,
}

/// Sorted set: members kept ordered by (score, member).
#[derive(Default)]
pub struct ZSet {
    pub members: Vec<(f64, String)>,
}

impl ZSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns true if the member is new (not merely re-scored).
    pub fn insert(&mut self, member: String, score: f64) -> bool {
        let added = !self.remove(&member);
        let at = self
            .members
            .partition_point(|(s, m)| s.total_cmp(&score).then_with(|| m.cmp(&member)).is_lt());
        self.members.insert(at, (score, member));
        added
    }

    pub fn remove(&mut self, member: &str) -> bool {
        match self.rank(member) {
            Some(i) => {
                self.members.remove(i);
                true
            }
            None => false,
        }
    }

    pub fn rank(&self, member: &str) -> Option<usize> {
        self.members.iter().position(|(_, m)| m == member)
    }

    pub fn score(&self, member: &str) -> Option<f64> {
        self.rank(member).map(|i| self.members[i].0)
    }
}

pub enum Value {
    Str(Vec<u8>),
    List(Vec<String>),
    Stream(Vec<StreamEntry>),
    ZSet(ZSet),
}

pub struct Entry {
    pub value: Value,
    pub expires_at: Option<Instant>,
    /// Changes on every write to this key. Used by WATCH/EXEC.
    pub version: u64,
}

pub type Db = Arc<Mutex<HashMap<String, Entry>>>;

pub fn new_db() -> Db {
    Arc::new(Mutex::new(HashMap::new()))
}

/// Versions are globally unique, so delete + recreate can't look "unchanged".
pub fn next_version() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

pub fn touch(map: &mut HashMap<String, Entry>, key: &str) {
    if let Some(e) = map.get_mut(key) {
        e.version = next_version();
    }
}

pub fn purge_if_expired(map: &mut HashMap<String, Entry>, key: &str) {
    if map.get(key).and_then(|e| e.expires_at).is_some_and(|t| Instant::now() >= t) {
        map.remove(key);
    }
}

pub fn snapshot(map: &HashMap<String, Entry>, key: &str) -> (bool, u64) {
    match map.get(key) {
        Some(e) => (true, e.version),
        None => (false, 0),
    }
}
