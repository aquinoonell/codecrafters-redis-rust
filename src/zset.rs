use crate::db::{next_version, touch, Db, Entry, Value, ZSet};
use crate::protocol::{bulk, error, integer, null_bulk, WRONGTYPE};

fn wrong_args(cmd: &str) -> Vec<u8> {
    error(&format!("ERR wrong number of arguments for '{cmd}' command"))
}

fn fmt_score(score: f64) -> String {
    if score == score.trunc() && score.is_finite() {
        format!("{}", score as i64)
    } else {
        format!("{score}")
    }
}

pub fn zadd(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 4 || (args.len() - 2) % 2 != 0 {
        return wrong_args("zadd");
    }
    let key = &args[1];
    if args[2..].iter().step_by(2).any(|s| !s.parse::<f64>().is_ok_and(|f| !f.is_nan())) {
        return error("ERR value is not a valid float");
    }
    let mut map = db.lock().unwrap();

    let entry = map.entry(key.clone()).or_insert_with(|| Entry {
        value: Value::ZSet(ZSet::new()),
        expires_at: None,
        version: next_version(),
    });
    let Value::ZSet(zset) = &mut entry.value else {
        return error(WRONGTYPE);
    };

    let mut added = 0;
    for pair in args[2..].chunks(2) {
        let Ok(score) = pair[0].parse::<f64>() else {
            return error("ERR value is not a valid float");
        };
        if zset.insert(pair[1].clone(), score) {
            added += 1;
        }
    }
    touch(&mut map, key);
    integer(added)
}

pub fn zrank(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 3 {
        return wrong_args("zrank");
    }
    let map = db.lock().unwrap();
    match map.get(&args[1]) {
        None => null_bulk(),
        Some(Entry { value: Value::ZSet(z), .. }) => match z.rank(&args[2]) {
            Some(r) => integer(r),
            None => null_bulk(),
        },
        Some(_) => error(WRONGTYPE),
    }
}

pub fn zscore(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 3 {
        return wrong_args("zscore");
    }
    let map = db.lock().unwrap();
    match map.get(&args[1]) {
        None => null_bulk(),
        Some(Entry { value: Value::ZSet(z), .. }) => match z.score(&args[2]) {
            Some(s) => bulk(&fmt_score(s)),
            None => null_bulk(),
        },
        Some(_) => error(WRONGTYPE),
    }
}

pub fn zcard(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("zcard");
    }
    let map = db.lock().unwrap();
    match map.get(&args[1]) {
        None => integer(0),
        Some(Entry { value: Value::ZSet(z), .. }) => integer(z.members.len()),
        Some(_) => error(WRONGTYPE),
    }
}

pub fn zrem(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 3 {
        return wrong_args("zrem");
    }
    let key = &args[1];
    let mut map = db.lock().unwrap();
    match map.get_mut(key) {
        None => integer(0),
        Some(Entry { value: Value::ZSet(z), .. }) => {
            let removed = z.remove(&args[2]);
            let empty = z.members.is_empty();
            if empty {
                map.remove(key);
            } else if removed {
                touch(&mut map, key);
            }
            integer(if removed { 1 } else { 0 })
        }
        Some(_) => error(WRONGTYPE),
    }
}

pub fn zrange(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 4 {
        return wrong_args("zrange");
    }
    let (Ok(mut start), Ok(mut stop)) = (args[2].parse::<i64>(), args[3].parse::<i64>()) else {
        return error("ERR value is not an integer or out of range");
    };

    let map = db.lock().unwrap();
    let members: Vec<String> = match map.get(&args[1]) {
        None => return crate::protocol::array_of_bulk(&[]),
        Some(Entry { value: Value::ZSet(z), .. }) => z.members.iter().map(|(_, m)| m.clone()).collect(),
        Some(_) => return error(WRONGTYPE),
    };

    let len = members.len() as i64;
    if start < 0 {
        start = (len + start).max(0);
    }
    if stop < 0 {
        stop = len + stop;
    } else {
        stop = stop.min(len - 1);
    }

    if start > stop || start >= len || len == 0 {
        crate::protocol::array_of_bulk(&[])
    } else {
        crate::protocol::array_of_bulk(&members[start as usize..=stop as usize])
    }
}

/// Used by GEOSEARCH / GEOPOS: a generic "all members with their scores"
/// accessor so geo.rs doesn't need to reach into ZSet internals directly.
pub fn zset_members(db: &Db, key: &str) -> Option<Vec<(f64, String)>> {
    let map = db.lock().unwrap();
    match map.get(key) {
        Some(Entry { value: Value::ZSet(z), .. }) => Some(z.members.clone()),
        _ => None,
    }
}
