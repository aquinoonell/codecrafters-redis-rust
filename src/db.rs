use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

pub enum Value {
    Str(String),
    List(Vec<String>),
}

pub struct Entry {
    pub value: Value,
    pub expires_at: Option<Instant>,
}

pub type Db = Arc<Mutex<HashMap<String, Entry>>>;
