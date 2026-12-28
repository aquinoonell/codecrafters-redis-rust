use crate::db::{next_version, touch, Db, Entry, Value};
use crate::protocol::{bulk_bytes, error, integer, WRONGTYPE};

fn wrong_args(cmd: &str) -> Vec<u8> {
    error(&format!("ERR wrong number of arguments for '{cmd}' command"))
}

pub fn setbit(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 4 {
        return wrong_args("setbit");
    }
    let key = &args[1];
    let Ok(offset) = args[2].parse::<usize>() else {
        return error("ERR bit offset is not an integer or out of range");
    };
    let Ok(bit) = args[3].parse::<u8>() else {
        return error("ERR bit is not an integer or out of range");
    };
    if bit > 1 {
        return error("ERR bit is not an integer or out of range");
    }

    let mut map = db.lock().unwrap();
    let entry = map.entry(key.clone()).or_insert_with(|| Entry {
        value: Value::Str(Vec::new()),
        expires_at: None,
        version: next_version(),
    });
    let Value::Str(bytes) = &mut entry.value else {
        return error(WRONGTYPE);
    };

    let byte_idx = offset / 8;
    let bit_idx = 7 - (offset % 8); // Redis bit 0 is the MSB of byte 0
    if bytes.len() <= byte_idx {
        bytes.resize(byte_idx + 1, 0);
    }
    let old = (bytes[byte_idx] >> bit_idx) & 1;
    if bit == 1 {
        bytes[byte_idx] |= 1 << bit_idx;
    } else {
        bytes[byte_idx] &= !(1 << bit_idx);
    }
    touch(&mut map, key);
    integer(old as usize)
}

pub fn getbit(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 3 {
        return wrong_args("getbit");
    }
    let Ok(offset) = args[2].parse::<usize>() else {
        return error("ERR bit offset is not an integer or out of range");
    };

    let map = db.lock().unwrap();
    let bytes: &[u8] = match map.get(&args[1]) {
        None => return integer(0),
        Some(Entry { value: Value::Str(b), .. }) => b,
        Some(_) => return error(WRONGTYPE),
    };
    let byte_idx = offset / 8;
    let bit_idx = 7 - (offset % 8);
    let bit = bytes.get(byte_idx).map(|b| (b >> bit_idx) & 1).unwrap_or(0);
    integer(bit as usize)
}

pub fn get_bytes(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("get");
    }
    let map = db.lock().unwrap();
    match map.get(&args[1]) {
        None => crate::protocol::null_bulk(),
        Some(Entry { value: Value::Str(b), .. }) => bulk_bytes(b),
        Some(_) => error(WRONGTYPE),
    }
}

pub fn strlen(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 {
        return wrong_args("strlen");
    }
    match db.lock().unwrap().get(&args[1]) {
        None => integer(0),
        Some(Entry { value: Value::Str(b), .. }) => integer(b.len()),
        Some(_) => error(WRONGTYPE),
    }
}

pub fn bitcount(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() != 2 && args.len() != 4 {
        return wrong_args("bitcount");
    }
    let map = db.lock().unwrap();
    let bytes: &[u8] = match map.get(&args[1]) {
        None => return integer(0),
        Some(Entry { value: Value::Str(b), .. }) => b,
        Some(_) => return error(WRONGTYPE),
    };

    let (start, end) = if args.len() == 4 {
        let (Ok(s), Ok(e)) = (args[2].parse::<i64>(), args[3].parse::<i64>()) else {
            return error("ERR value is not an integer or out of range");
        };
        (s, e)
    } else {
        (0, -1)
    };

    let len = bytes.len() as i64;
    let start = if start < 0 { (len + start).max(0) } else { start };
    let mut end = if end < 0 { len + end } else { end.min(len - 1) };
    if len == 0 {
        return integer(0);
    }
    end = end.clamp(-1, len - 1);

    if start > end || start >= len {
        return integer(0);
    }
    let count: u32 = bytes[start as usize..=end as usize]
        .iter()
        .map(|b| b.count_ones())
        .sum();
    integer(count as usize)
}

pub fn bitop(args: &[String], db: &Db) -> Vec<u8> {
    if args.len() < 4 {
        return wrong_args("bitop");
    }
    let op = args[1].to_uppercase();
    let dest = args[2].clone();
    let sources = &args[3..];

    let mut map = db.lock().unwrap();
    let mut source_bytes: Vec<Vec<u8>> = Vec::new();
    for key in sources {
        match map.get(key) {
            None => source_bytes.push(Vec::new()),
            Some(Entry { value: Value::Str(b), .. }) => source_bytes.push(b.clone()),
            Some(_) => return error(WRONGTYPE),
        }
    }

    let max_len = source_bytes.iter().map(|b| b.len()).max().unwrap_or(0);
    let mut result = vec![0u8; max_len];

    match op.as_str() {
        "AND" => {
            for i in 0..max_len {
                let mut v = 0xFFu8;
                for sb in &source_bytes {
                    v &= *sb.get(i).unwrap_or(&0);
                }
                result[i] = v;
            }
        }
        "OR" => {
            for i in 0..max_len {
                let mut v = 0u8;
                for sb in &source_bytes {
                    v |= *sb.get(i).unwrap_or(&0);
                }
                result[i] = v;
            }
        }
        "XOR" => {
            for i in 0..max_len {
                let mut v = 0u8;
                for sb in &source_bytes {
                    v ^= *sb.get(i).unwrap_or(&0);
                }
                result[i] = v;
            }
        }
        "NOT" => {
            if source_bytes.len() != 1 {
                return error("ERR BITOP NOT must be called with a single source key.");
            }
            result = source_bytes[0].iter().map(|b| !b).collect();
        }
        _ => return error("ERR syntax error"),
    }

    let result_len = result.len();
    if result_len == 0 {
        map.remove(&dest);
    } else {
        map.insert(
            dest.clone(),
            Entry {
                value: Value::Str(result),
                expires_at: None,
                version: next_version(),
            },
        );
    }
    integer(result_len)
}
