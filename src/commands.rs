use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::blocking::Waiters;
use crate::db::{touch, Db, Entry, StreamEntry, Value};
use crate::protocol::{bulk, error, integer, integer_i64, null_array, null_bulk, simple, Resp, WRONGTYPE};

/// Every command name this server understands. Used by MULTI-queueing to
/// decide whether to mark a transaction dirty (unknown command queued).
pub fn is_known_command(name: &str) -> bool {
    matches!(
        name,
        "PING" | "ECHO" | "SET" | "GET" | "INCR" | "TYPE"
            | "RPUSH" | "LPUSH" | "LRANGE" | "LPOP" | "LLEN" | "BLPOP"
            | "XADD" | "XRANGE" | "XREAD"
            | "MULTI" | "EXEC" | "DISCARD" | "WATCH" | "UNWATCH"
    )
}

/// Dispatches every command EXCEPT MULTI/EXEC/DISCARD/WATCH/UNWATCH, which
/// are connection-state concerns handled directly in main.rs's handle().
pub async fn execute(args: &[String], db: &Db, waiters: &Arc<Waiters>) -> Vec<u8> {
    let Some(name) = args.first() else {
        return error("ERR empty command");
    };

    match name.to_uppercase().as_str() {
        "PING" => simple("PONG"),
        "ECHO" => echo(args),
        "SET" => set(args, db),
        "GET" => get(args, db),
        "INCR" => incr(args, db),
        "TYPE" => type_cmd(args, db),
        "RPUSH" => rpush(args, db, waiters),
        "LPUSH" => lpush(args, db, waiters),
        "LRANGE" => lrange(args, db),
        "LPOP" => lpop(args, db),
        "LLEN" => llen(args, db),
        "BLPOP" => blpop(args, db, waiters).await,
        "XADD" => xadd(args, db, waiters),
        "XRANGE" => xrange(args, db),
        "XREAD" => xread(args, db, waiters).await,
        _ => error("ERR unknown command"),
    }
}

fn wrong_args(cmd: &str) -> Vec<u8> {
    error(&format!(
        "ERR wrong number of arguments for '{cmd}' command"
    ))
}

// ======================== Strings ========================

fn echo(args: &[String]) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("echo");
    }
    bulk(&args[1])
}

fn set(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 3 {
        return wrong_args("set");
    }

    let mut expires_at = None;
    if args.len() >= 5 && args[3].eq_ignore_ascii_case("PX") {
        let Ok(ms) = args[4].parse::<u64>() else {
            return error("ERR value is not an integer or out of range");
        };
        expires_at = Some(std::time::Instant::now() + Duration::from_millis(ms));
    }

    let mut map = db.lock().unwrap();
    let new_version = map.get(&args[1]).map(|e| e.version + 1).unwrap_or(0);
    map.insert(
        args[1].clone(),
        Entry {
            value: Value::Str(args[2].clone()),
            expires_at,
            version: new_version,
        },
    );
    simple("OK")
}

fn get(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("get");
    }

    let mut map = db.lock().unwrap();

    let expired = match map.get(&args[1]) {
        Some(e) => e.expires_at.is_some_and(|t| std::time::Instant::now() >= t),
        None => false,
    };
    if expired {
        map.remove(&args[1]);
    }

    match map.get(&args[1]) {
        Some(Entry {
            value: Value::Str(s),
            ..
        }) => bulk(s),
        Some(_) => error(WRONGTYPE),
        None => null_bulk(),
    }
}

fn incr(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("incr");
    }
    let key = &args[1];
    let mut map = db.lock().unwrap();

    let (current, prior_version, prior_expires) = match map.get(key) {
        Some(Entry {
            value: Value::Str(s),
            version,
            expires_at,
        }) => match s.parse::<i64>() {
            Ok(n) => (n, *version, *expires_at),
            Err(_) => return error("ERR value is not an integer or out of range"),
        },
        Some(_) => return error(WRONGTYPE),
        None => (0, 0, None),
    };

    let Some(new_val) = current.checked_add(1) else {
        return error("ERR increment or decrement would overflow");
    };

    map.insert(
        key.clone(),
        Entry {
            value: Value::Str(new_val.to_string()),
            expires_at: prior_expires,
            version: prior_version + 1,
        },
    );
    integer_i64(new_val)
}

fn type_cmd(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("type");
    }
    let map = db.lock().unwrap();
    let t = match map.get(&args[1]) {
        Some(Entry {
            value: Value::Str(_),
            ..
        }) => "string",
        Some(Entry {
            value: Value::List(_),
            ..
        }) => "list",
        Some(Entry {
            value: Value::Stream(_),
            ..
        }) => "stream",
        None => "none",
    };
    simple(t)
}

// ======================== Lists ========================

fn rpush(args: &[String], db: &Db, waiters: &Arc<Waiters>) -> Vec<u8> {
    if args.len() < 3 {
        return wrong_args("rpush");
    }
    let key = args[1].clone();
    let mut map = db.lock().unwrap();

    let existing_len = match map.get(&key) {
        Some(Entry {
            value: Value::List(l),
            ..
        }) => l.len(),
        Some(_) => return error(WRONGTYPE),
        None => 0,
    };

    let reply_len = existing_len + (args.len() - 2);
    let mut to_store = Vec::new();
    for item in &args[2..] {
        if let Some(tx) = waiters.take_oldest_list_waiter(&key) {
            let _ = tx.send(item.clone());
        } else {
            to_store.push(item.clone());
        }
    }

    if !to_store.is_empty() {
        let entry = map.entry(key.clone()).or_insert_with(|| Entry {
            value: Value::List(Vec::new()),
            expires_at: None,
            version: 0,
        });
        match &mut entry.value {
            Value::List(list) => list.extend(to_store),
            _ => return error(WRONGTYPE),
        }
    }
    touch(&mut map, &key);
    integer(reply_len)
}

fn lpush(args: &[String], db: &Db, waiters: &Arc<Waiters>) -> Vec<u8> {
    if args.len() < 3 {
        return wrong_args("lpush");
    }
    let key = args[1].clone();
    let mut map = db.lock().unwrap();

    let existing_len = match map.get(&key) {
        Some(Entry {
            value: Value::List(l),
            ..
        }) => l.len(),
        Some(_) => return error(WRONGTYPE),
        None => 0,
    };
    let reply_len = existing_len + (args.len() - 2);

    // LPUSH inserts each argument at the front in turn, so the *last*
    // argument ends up frontmost. Build that resulting prefix first...
    let mut prefix: VecDeque<String> = VecDeque::new();
    for item in &args[2..] {
        prefix.push_front(item.clone());
    }
    // ...then hand off from the front of it to the oldest blocked client(s).
    while let Some(front_item) = prefix.front().cloned() {
        if let Some(tx) = waiters.take_oldest_list_waiter(&key) {
            prefix.pop_front();
            let _ = tx.send(front_item);
        } else {
            break;
        }
    }

    if !prefix.is_empty() {
        let entry = map.entry(key.clone()).or_insert_with(|| Entry {
            value: Value::List(Vec::new()),
            expires_at: None,
            version: 0,
        });
        match &mut entry.value {
            Value::List(list) => {
                for item in prefix.into_iter().rev() {
                    list.insert(0, item);
                }
            }
            _ => return error(WRONGTYPE),
        }
    }
    touch(&mut map, &key);
    integer(reply_len)
}

fn lrange(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 4 {
        return wrong_args("lrange");
    }
    let (Ok(start), Ok(stop)) = (args[2].parse::<i64>(), args[3].parse::<i64>()) else {
        return error("ERR value is not an integer or out of range");
    };

    let map = db.lock().unwrap();
    match map.get(&args[1]) {
        None => crate::protocol::array_of_bulk(&[]),
        Some(Entry {
            value: Value::List(list),
            ..
        }) => {
            let len = list.len() as i64;
            let start = if start < 0 { (len + start).max(0) } else { start };
            let stop = if stop < 0 { len + stop } else { stop.min(len - 1) };

            if start > stop || start >= len {
                crate::protocol::array_of_bulk(&[])
            } else {
                crate::protocol::array_of_bulk(&list[start as usize..=stop as usize])
            }
        }
        Some(_) => error(WRONGTYPE),
    }
}

fn llen(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("llen");
    }
    let map = db.lock().unwrap();
    match map.get(&args[1]) {
        None => integer(0),
        Some(Entry {
            value: Value::List(list),
            ..
        }) => integer(list.len()),
        Some(_) => error(WRONGTYPE),
    }
}

fn lpop(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 2 || args.len() > 3 {
        return wrong_args("lpop");
    }

    let count = if args.len() == 3 {
        match args[2].parse::<usize>() {
            Ok(n) => Some(n),
            Err(_) => return error("ERR value is not an integer or out of range"),
        }
    } else {
        None
    };

    let mut map = db.lock().unwrap();
    let Some(entry) = map.get_mut(&args[1]) else {
        return match count {
            Some(_) => b"*-1\r\n".to_vec(),
            None => null_bulk(),
        };
    };

    let Value::List(list) = &mut entry.value else {
        return error(WRONGTYPE);
    };

    let response = match count {
        None => {
            if list.is_empty() {
                null_bulk()
            } else {
                bulk(&list.remove(0))
            }
        }
        Some(n) => {
            let n = n.min(list.len());
            let popped: Vec<String> = list.drain(..n).collect();
            crate::protocol::array_of_bulk(&popped)
        }
    };
    if list.is_empty() {
        map.remove(&args[1]);
    }
    response
}

/// BLPOP key timeout. In this course's base stage `timeout` is always "0"
/// (block indefinitely); later stages add real timeouts, handled here too.
async fn blpop(args: &[String], db: &Db, waiters: &Arc<Waiters>) -> Vec<u8> {
    if args.len() != 3 {
        return wrong_args("blpop");
    }
    let key = args[1].clone();
    let timeout_secs: f64 = match args[2].parse() {
        Ok(v) => v,
        Err(_) => return error("ERR timeout is not a float or out of range"),
    };
    if timeout_secs < 0.0 {
        return error("ERR timeout is negative");
    }

    // Fast path: an element is already sitting in the list.
    {
        let mut map = db.lock().unwrap();
        if let Some(Entry {
            value: Value::List(list),
            ..
        }) = map.get_mut(&key)
        {
            if !list.is_empty() {
                let val = list.remove(0);
                let empty = list.is_empty();
                if empty {
                    map.remove(&key);
                } else {
                    touch(&mut map, &key);
                }
                return Resp::Array(vec![Resp::Bulk(key), Resp::Bulk(val)]).encode();
            }
        }
    }

    // Slow path: register and wait. RPUSH/LPUSH will hand the value
    // straight to this receiver, bypassing the stored list entirely.
    let mut rx = waiters.register_list(&key);

    let result = if timeout_secs > 0.0 {
        match tokio::time::timeout(Duration::from_secs_f64(timeout_secs), &mut rx).await {
            Ok(Ok(val)) => Some(val),
            Ok(Err(_)) => None, // sender side dropped without sending
            // Timed out: a push could have handed us a value in the tiny
            // race window right at the deadline. rx is NOT consumed by
            // timeout() here (we passed &mut rx), so we can still check.
            Err(_) => rx.try_recv().ok(),
        }
    } else {
        rx.await.ok()
    };

    match result {
        Some(val) => Resp::Array(vec![Resp::Bulk(key), Resp::Bulk(val)]).encode(),
        None => null_array(),
    }
}

// ======================== Streams ========================

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn parse_stream_id_input(input: &str, last: (u64, u64)) -> Result<(u64, u64), String> {
    if input == "*" {
        let ms = now_ms();
        let seq = if ms == last.0 { last.1 + 1 } else { 0 };
        return Ok((ms, seq));
    }
    if let Some(ms_str) = input.strip_suffix("-*") {
        let ms: u64 = ms_str
            .parse()
            .map_err(|_| "ERR Invalid stream ID specified as stream command argument".to_string())?;
        let seq = if ms == last.0 { last.1 + 1 } else { 0 };
        return Ok((ms, seq));
    }
    let mut parts = input.splitn(2, '-');
    let ms: u64 = parts
        .next()
        .unwrap()
        .parse()
        .map_err(|_| "ERR Invalid stream ID specified as stream command argument".to_string())?;
    let seq: u64 = match parts.next() {
        Some(s) => s
            .parse()
            .map_err(|_| "ERR Invalid stream ID specified as stream command argument".to_string())?,
        None => 0,
    };
    Ok((ms, seq))
}

fn xadd(args: &[String], db: &Db, waiters: &Arc<Waiters>) -> Vec<u8> {
    if args.len() < 5 || (args.len() - 3) % 2 != 0 {
        return wrong_args("xadd");
    }
    let key = args[1].clone();
    let id_arg = &args[2];

    let mut map = db.lock().unwrap();
    let stream_exists = map.contains_key(&key);
    let last_id = match map.get(&key) {
        Some(Entry {
            value: Value::Stream(entries),
            ..
        }) => entries.last().map(|e| e.id).unwrap_or((0, 0)),
        Some(_) => return error(WRONGTYPE),
        None => (0, 0),
    };

    let id = match parse_stream_id_input(id_arg, last_id) {
        Ok(id) => id,
        Err(e) => return error(&e),
    };

    if id == (0, 0) {
        return error("ERR The ID specified in XADD must be greater than 0-0");
    }
    if stream_exists && id <= last_id {
        return error("ERR The ID specified in XADD is equal or smaller than the target stream top item");
    }

    let mut fields = Vec::new();
    for pair in args[3..].chunks(2) {
        fields.push((pair[0].clone(), pair[1].clone()));
    }

    let entry = map.entry(key.clone()).or_insert_with(|| Entry {
        value: Value::Stream(Vec::new()),
        expires_at: None,
        version: 0,
    });
    match &mut entry.value {
        Value::Stream(entries) => entries.push(StreamEntry { id, fields }),
        _ => return error(WRONGTYPE),
    }
    touch(&mut map, &key);
    drop(map);
    waiters.notify_stream(&key);

    bulk(&format!("{}-{}", id.0, id.1))
}

fn parse_range_id(s: &str, is_start: bool) -> Option<(u64, u64)> {
    if s == "-" {
        return Some((0, 0));
    }
    if s == "+" {
        return Some((u64::MAX, u64::MAX));
    }
    let mut parts = s.splitn(2, '-');
    let ms: u64 = parts.next()?.parse().ok()?;
    let seq: u64 = match parts.next() {
        Some(x) => x.parse().ok()?,
        None => {
            if is_start {
                0
            } else {
                u64::MAX
            }
        }
    };
    Some((ms, seq))
}

fn stream_entry_to_resp(e: &StreamEntry) -> Resp {
    Resp::Array(vec![
        Resp::Bulk(format!("{}-{}", e.id.0, e.id.1)),
        Resp::Array(
            e.fields
                .iter()
                .flat_map(|(k, v)| vec![Resp::Bulk(k.clone()), Resp::Bulk(v.clone())])
                .collect(),
        ),
    ])
}

fn xrange(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 4 {
        return wrong_args("xrange");
    }
    let key = &args[1];
    let Some(start) = parse_range_id(&args[2], true) else {
        return error("ERR Invalid stream ID specified as stream command argument");
    };
    let Some(end) = parse_range_id(&args[3], false) else {
        return error("ERR Invalid stream ID specified as stream command argument");
    };

    let map = db.lock().unwrap();
    let entries: Vec<StreamEntry> = match map.get(key) {
        Some(Entry {
            value: Value::Stream(e),
            ..
        }) => e.clone(),
        Some(_) => return error(WRONGTYPE),
        None => Vec::new(),
    };

    let result: Vec<Resp> = entries
        .iter()
        .filter(|e| e.id >= start && e.id <= end)
        .map(stream_entry_to_resp)
        .collect();
    Resp::Array(result).encode()
}

fn resolve_last_id(entries: &[StreamEntry]) -> (u64, u64) {
    entries.last().map(|e| e.id).unwrap_or((0, 0))
}

fn parse_xread_after_id(s: &str, current_last: (u64, u64)) -> Option<(u64, u64)> {
    if s == "$" {
        return Some(current_last);
    }
    let mut parts = s.splitn(2, '-');
    let ms: u64 = parts.next()?.parse().ok()?;
    let seq: u64 = match parts.next() {
        Some(x) => x.parse().ok()?,
        None => 0,
    };
    Some((ms, seq))
}

fn collect_xread(db: &Db, keys: &[String], after_ids: &[(u64, u64)]) -> Vec<Resp> {
    let map = db.lock().unwrap();
    let mut out = Vec::new();
    for (key, after) in keys.iter().zip(after_ids.iter()) {
        if let Some(Entry {
            value: Value::Stream(entries),
            ..
        }) = map.get(key)
        {
            let matched: Vec<Resp> = entries
                .iter()
                .filter(|e| e.id > *after)
                .map(stream_entry_to_resp)
                .collect();
            if !matched.is_empty() {
                out.push(Resp::Array(vec![Resp::Bulk(key.clone()), Resp::Array(matched)]));
            }
        }
    }
    out
}

async fn xread(args: &[String], db: &Db, waiters: &Arc<Waiters>) -> Vec<u8> {
    let mut i = 1;
    let mut block: Option<u64> = None;
    if i < args.len() && args[i].eq_ignore_ascii_case("BLOCK") {
        let Some(ms_str) = args.get(i + 1) else {
            return wrong_args("xread");
        };
        let Ok(ms) = ms_str.parse::<u64>() else {
            return error("ERR timeout is not an integer or out of range");
        };
        block = Some(ms);
        i += 2;
    }
    if i >= args.len() || !args[i].eq_ignore_ascii_case("STREAMS") {
        return error("ERR syntax error");
    }
    i += 1;
    let remaining = &args[i..];
    if remaining.is_empty() || remaining.len() % 2 != 0 {
        return error(
            "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.",
        );
    }
    let n = remaining.len() / 2;
    let keys: Vec<String> = remaining[..n].to_vec();
    let ids = &remaining[n..];

    // Resolve "$" against current state up front (must happen before we
    // start waiting, so we only see entries added *after* this call).
    let mut after_ids = Vec::with_capacity(n);
    {
        let map = db.lock().unwrap();
        for (key, id_str) in keys.iter().zip(ids.iter()) {
            let last = match map.get(key) {
                Some(Entry {
                    value: Value::Stream(e),
                    ..
                }) => resolve_last_id(e),
                _ => (0, 0),
            };
            match parse_xread_after_id(id_str, last) {
                Some(id) => after_ids.push(id),
                None => return error("ERR Invalid stream ID specified as stream command argument"),
            }
        }
    }

    let first = collect_xread(db, &keys, &after_ids);
    if !first.is_empty() {
        return Resp::Array(first).encode();
    }
    let Some(block_ms) = block else {
        return null_array();
    };

    // Wait on whichever watched stream gets new data first. Each stream's
    // Notify lives behind a shared Arc, so a write to ANY of them wakes us.
    let (tx, mut rx_ch) = tokio::sync::mpsc::channel::<()>(keys.len().max(1));
    let mut tasks = Vec::new();
    for key in &keys {
        let notify = waiters.stream_notify(key);
        let tx = tx.clone();
        tasks.push(tokio::spawn(async move {
            notify.notified().await;
            let _ = tx.send(()).await;
        }));
    }
    drop(tx);

    let wait_and_recheck = async {
        loop {
            if rx_ch.recv().await.is_none() {
                return Vec::new();
            }
            let hits = collect_xread(db, &keys, &after_ids);
            if !hits.is_empty() {
                return hits;
            }
        }
    };

    let hits = if block_ms == 0 {
        wait_and_recheck.await
    } else {
        match tokio::time::timeout(Duration::from_millis(block_ms), wait_and_recheck).await {
            Ok(hits) => hits,
            Err(_) => Vec::new(),
        }
    };
    for t in &tasks {
        t.abort();
    }

    if hits.is_empty() {
        null_array()
    } else {
        Resp::Array(hits).encode()
    }
}
