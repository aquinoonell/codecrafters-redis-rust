use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone)]
pub struct StreamEntry {
    pub id: (u64, u64),
    pub fields: Vec<(String, String)>,
}

pub enum Value {
    Str(String),
    List(Vec<String>),
    Stream(Vec<StreamEntry>),
}

pub struct Entry {
    pub value: Value,
    pub expires_at: Option<Instant>,
    /// Bumped on every write to this key. Used by WATCH/EXEC to detect
    /// whether a watched key changed since it was watched.
    pub version: u64,
}

pub type Db = Arc<Mutex<HashMap<String, Entry>>>;

pub fn new_db() -> Db {
    Arc::new(Mutex::new(HashMap::new()))
}

/// Bump the version counter of a key that was just mutated in place
/// (e.g. a list that had elements pushed/popped on an existing Entry).
/// For commands that replace the whole Entry (SET, INCR), compute the
/// new version yourself as `old_version + 1` and set it directly instead.
pub fn touch(map: &mut HashMap<String, Entry>, key: &str) {
    if let Some(e) = map.get_mut(key) {
        e.version += 1;
    }
}

/// A snapshot of whether a key existed and, if so, its version — used by
/// WATCH. Comparing on EXEC catches both "value changed" (version differs)
/// and "key was created/deleted" (existed flag differs) even though a
/// freshly created key also starts at version 0.
pub fn snapshot(map: &HashMap<String, Entry>, key: &str) -> (bool, u64) {
    match map.get(key) {
        Some(e) => (true, e.version),
        None => (false, 0),
    }
}
