use std::time::{Duration, Instant};

use crate::db::{Db, Entry, Value};
use crate::protocol::{WRONGTYPE, array_of_bulk, bulk, error, integer, null_bulk, simple};

pub fn execute(args: &[String], db: &Db) -> Vec<u8> {
    let Some(name) = args.first() else {
        return error("ERR empty command");
    };

    match name.to_uppercase().as_str() {
        "PING" => simple("PONG"),
        "ECHO" => echo(args),
        "SET" => set(args, db),
        "GET" => get(args, db),
        "RPUSH" => rpush(args, db),
        "LRANGE" => lrange(args, db),
        "LPUSH" => lpush(args, db),
        "LPOP" => lpop(args, db),
        "LLEN" => llen(args, db),
        _ => error("ERR unknown command"),
    }
}

fn wrong_args(cmd: &str) -> Vec<u8> {
    error(&format!(
        "ERR wrong number of arguments for '{cmd}' command"
    ))
}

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
    // Optional: PX <milliseconds>
    if args.len() >= 5 && args[3].eq_ignore_ascii_case("PX") {
        let Ok(ms) = args[4].parse::<u64>() else {
            return error("ERR value is not an integer or out of range");
        };
        expires_at = Some(Instant::now() + Duration::from_millis(ms));
    }

    db.lock().unwrap().insert(
        args[1].clone(),
        Entry {
            value: Value::Str(args[2].clone()),
            expires_at,
        },
    );
    simple("OK")
}

fn get(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("get");
    }

    let mut map = db.lock().unwrap();

    // Lazy expiry: remove the key if its deadline has passed
    let expired = match map.get(&args[1]) {
        Some(e) => e.expires_at.is_some_and(|t| Instant::now() >= t),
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

fn rpush(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 3 {
        return wrong_args("rpush");
    }

    let mut map = db.lock().unwrap();
    let entry = map.entry(args[1].clone()).or_insert_with(|| Entry {
        value: Value::List(Vec::new()),
        expires_at: None,
    });

    match &mut entry.value {
        Value::List(list) => {
            list.extend(args[2..].iter().cloned());
            integer(list.len())
        }
        _ => error(WRONGTYPE),
    }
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
        None => array_of_bulk(&[]),
        Some(Entry {
            value: Value::List(list),
            ..
        }) => {
            let len = list.len() as i64;
            let start = if start < 0 {
                (len + start).max(0)
            } else {
                start
            };
            let stop = if stop < 0 {
                len + stop
            } else {
                stop.min(len - 1)
            };

            if start > stop || start >= len {
                array_of_bulk(&[])
            } else {
                array_of_bulk(&list[start as usize..=stop as usize])
            }
        }
        Some(_) => error(WRONGTYPE),
    }
}
fn lpush(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 3 {
        return wrong_args("lpush");
    }

    let mut map = db.lock().unwrap();
    let entry = map.entry(args[1].clone()).or_insert_with(|| Entry {
        value: Value::List(Vec::new()),
        expires_at: None,
    });

    match &mut entry.value {
        Value::List(list) => {
            for item in &args[2..] {
                list.insert(0, item.clone());
            }
            integer(list.len())
        }
        _ => error(WRONGTYPE),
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
            array_of_bulk(&popped)
        }
    };
    if list.is_empty() {
        map.remove(&args[1]);
    }
    response
}
