use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::blocking::Waiters;
use crate::db::{next_version, touch, Db, Entry, StreamEntry, Value};
use crate::{bitmap, geo, zset};
use crate::protocol::{bulk, error, integer, integer_i64, null_array, null_bulk, simple, Resp, WRONGTYPE};

/// Used by MULTI to decide whether a command can be queued.
pub fn is_known_command(name: &str) -> bool {
    matches!(
        name,
        "PING" | "ECHO" | "SET" | "GET" | "INCR" | "TYPE" | "DEL" | "KEYS"
            | "RPUSH" | "LPUSH" | "LRANGE" | "LPOP" | "LLEN" | "BLPOP"
            | "XADD" | "XRANGE" | "XREAD"
            | "ZADD" | "ZRANK" | "ZSCORE" | "ZCARD" | "ZREM" | "ZRANGE"
            | "GEOADD" | "GEOPOS" | "GEODIST" | "GEOSEARCH"
            | "STRLEN" | "SETBIT" | "GETBIT" | "BITCOUNT" | "BITOP"
            | "INFO" | "CONFIG" | "PUBLISH" | "ACL" | "COMMAND" | "WAIT"
    )
}

/// Commands that change data: these go to the AOF and to replicas.
pub fn is_write(name: &str) -> bool {
    matches!(
        name,
        "SET" | "INCR" | "DEL" | "RPUSH" | "LPUSH" | "LPOP" | "XADD" | "ZADD"
            | "ZREM" | "GEOADD" | "SETBIT" | "BITOP"
    )
}

/// Runs a data command without ever blocking. Blocking forms of BLPOP and
/// XREAD are handled by the connection loop.
pub fn execute(args: &[String], db: &Db, waiters: &Arc<Waiters>) -> Vec<u8> {
    let Some(name) = args.first() else {
        return error("ERR empty command");
    };

    match name.to_uppercase().as_str() {
        "PING" => simple("PONG"),
        "ECHO" => echo(args),
        "SET" => set(args, db),
        "GET" => bitmap::get_bytes(args, db),
        "INCR" => incr(args, db),
        "TYPE" => type_cmd(args, db),
        "DEL" => del(args, db),
        "KEYS" => keys(args, db),
        "RPUSH" => rpush(args, db, waiters),
        "LPUSH" => lpush(args, db, waiters),
        "LRANGE" => lrange(args, db),
        "LPOP" => lpop(args, db),
        "LLEN" => llen(args, db),
        "BLPOP" if args.len() == 3 => try_blpop(&args[1], db).unwrap_or_else(null_array),
        "BLPOP" => wrong_args("blpop"),
        "XADD" => xadd(args, db, waiters),
        "XRANGE" => xrange(args, db),
        "XREAD" => match XRead::parse(args, db) {
            Ok(x) => x.poll(db).unwrap_or_else(null_array),
            Err(e) => e,
        },
        "ZADD" => zset::zadd(args, db),
        "ZRANK" => zset::zrank(args, db),
        "ZSCORE" => zset::zscore(args, db),
        "ZCARD" => zset::zcard(args, db),
        "ZREM" => zset::zrem(args, db),
        "ZRANGE" => zset::zrange(args, db),
        "GEOADD" => geo::geoadd(args, db),
        "GEOPOS" => geo::geopos(args, db),
        "GEODIST" => geo::geodist(args, db),
        "GEOSEARCH" => geo::geosearch(args, db),
        "SETBIT" => bitmap::setbit(args, db),
        "GETBIT" => bitmap::getbit(args, db),
        "STRLEN" => bitmap::strlen(args, db),
        "BITCOUNT" => bitmap::bitcount(args, db),
        "BITOP" => bitmap::bitop(args, db),
        _ => error(&format!("ERR unknown command '{name}'")),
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
    if args.len() >= 5 {
        let Ok(n) = args[4].parse::<u64>() else {
            return error("ERR value is not an integer or out of range");
        };
        let ms = match args[3].to_uppercase().as_str() {
            "PX" => n,
            "EX" => n.saturating_mul(1000),
            "PXAT" => n.saturating_sub(now_ms()), // used by AOF replay
            _ => return error("ERR syntax error"),
        };
        expires_at = std::time::Instant::now().checked_add(Duration::from_millis(ms));
    }

    let mut map = db.lock().unwrap();
    map.insert(
        args[1].clone(),
        Entry {
            value: Value::Str(args[2].clone().into_bytes()),
            expires_at,
            version: next_version(),
        },
    );
    simple("OK")
}

fn del(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 2 {
        return wrong_args("del");
    }
    let mut map = db.lock().unwrap();
    integer(args[1..].iter().filter(|k| map.remove(*k).is_some()).count())
}

fn keys(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("keys");
    }
    let map = db.lock().unwrap();
    let now = std::time::Instant::now();
    let found: Vec<String> = map
        .iter()
        .filter(|(k, e)| e.expires_at.map_or(true, |t| t > now) && glob(args[1].as_bytes(), k.as_bytes()))
        .map(|(k, _)| k.clone())
        .collect();
    crate::protocol::array_of_bulk(&found)
}

/// Minimal glob matching: `*` and `?`.
fn glob(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t, mut star) = (0, 0, None);
    while t < text.len() {
        if p < pattern.len() && pattern[p] == b'*' {
            star = Some((p, t));
            p += 1;
        } else if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if let Some((sp, st)) = star {
            p = sp + 1;
            t = st + 1;
            star = Some((sp, st + 1));
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|&c| c == b'*')
}

fn incr(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("incr");
    }
    let key = &args[1];
    let mut map = db.lock().unwrap();

    let (current, prior_expires) = match map.get(key) {
        Some(Entry { value: Value::Str(s), expires_at, .. }) => {
            match std::str::from_utf8(s).ok().and_then(|s| s.parse::<i64>().ok()) {
                Some(n) => (n, *expires_at),
                None => return error("ERR value is not an integer or out of range"),
            }
        }
        Some(_) => return error(WRONGTYPE),
        None => (0, None),
    };

    let Some(new_val) = current.checked_add(1) else {
        return error("ERR increment or decrement would overflow");
    };

    map.insert(
        key.clone(),
        Entry {
            value: Value::Str(new_val.to_string().into_bytes()),
            expires_at: prior_expires,
            version: next_version(),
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
        Some(Entry {
            value: Value::ZSet(_),
            ..
        }) => "zset",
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
        if let Err(item) = waiters.hand_off(&key, item.clone()) {
            to_store.push(item);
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
    while let Some(item) = prefix.pop_front() {
        if let Err(item) = waiters.hand_off(&key, item) {
            prefix.push_front(item);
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
    } else {
        touch(&mut map, &args[1]);
    }
    response
}

/// True if BLPOP can answer right away (an element, or a type error).
pub fn try_blpop_ready(key: &str, db: &Db) -> bool {
    match db.lock().unwrap().get(key) {
        None => false,
        Some(Entry { value: Value::List(l), .. }) => !l.is_empty(),
        Some(_) => true,
    }
}

/// Pops immediately if the list has an element.
pub fn try_blpop(key: &str, db: &Db) -> Option<Vec<u8>> {
    let mut map = db.lock().unwrap();
    let val = match map.get_mut(key) {
        Some(Entry { value: Value::List(list), .. }) if !list.is_empty() => list.remove(0),
        Some(Entry { value: Value::List(_), .. }) | None => return None,
        Some(_) => return Some(error(WRONGTYPE)),
    };
    if matches!(map.get(key), Some(Entry { value: Value::List(l), .. }) if l.is_empty()) {
        map.remove(key);
    } else {
        touch(&mut map, key);
    }
    Some(blpop_reply(key, val))
}

pub fn blpop_reply(key: &str, val: String) -> Vec<u8> {
    Resp::Array(vec![Resp::Bulk(key.to_string()), Resp::Bulk(val)]).encode()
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
        // Never go backwards, even if the clock does.
        return Ok(if ms > last.0 { (ms, 0) } else { (last.0, last.1 + 1) });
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
    waiters.notify_streams();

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

/// A parsed XREAD, with `$` already resolved to a concrete ID.
pub struct XRead {
    pub block: Option<u64>,
    keys: Vec<String>,
    after_ids: Vec<(u64, u64)>,
}

impl XRead {
    pub fn parse(args: &[String], db: &Db) -> Result<XRead, Vec<u8>> {
        let mut i = 1;
        let mut block = None;
        if args.get(i).is_some_and(|a| a.eq_ignore_ascii_case("BLOCK")) {
            let ms = args.get(i + 1).and_then(|s| s.parse::<u64>().ok());
            block = Some(ms.ok_or_else(|| error("ERR timeout is not an integer or out of range"))?);
            i += 2;
        }
        if !args.get(i).is_some_and(|a| a.eq_ignore_ascii_case("STREAMS")) {
            return Err(error("ERR syntax error"));
        }
        let remaining = &args[i + 1..];
        if remaining.is_empty() || remaining.len() % 2 != 0 {
            return Err(error("ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified."));
        }
        let (keys, ids) = remaining.split_at(remaining.len() / 2);

        let map = db.lock().unwrap();
        let mut after_ids = Vec::new();
        for (key, id) in keys.iter().zip(ids) {
            let last = match map.get(key) {
                Some(Entry { value: Value::Stream(e), .. }) => resolve_last_id(e),
                _ => (0, 0),
            };
            after_ids.push(parse_xread_after_id(id, last).ok_or_else(|| {
                error("ERR Invalid stream ID specified as stream command argument")
            })?);
        }
        Ok(XRead { block, keys: keys.to_vec(), after_ids })
    }

    /// The reply, if any stream has new entries.
    pub fn poll(&self, db: &Db) -> Option<Vec<u8>> {
        let hits = collect_xread(db, &self.keys, &self.after_ids);
        (!hits.is_empty()).then(|| Resp::Array(hits).encode())
    }
}
