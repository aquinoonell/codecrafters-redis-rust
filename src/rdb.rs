use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::db::{next_version, Entry, Value};

/// Loads an RDB file (if it exists) and returns the keys/values/expiries
/// found in it. Supports what the course's RDB-reading stages need:
/// string values, with or without a millisecond/second expiry, across
/// multiple keys. Does not support LZF-compressed strings, lists, hashes,
/// or other RDB-native collection types.
pub fn load_rdb(dir: &str, dbfilename: &str) -> HashMap<String, Entry> {
    let mut out = HashMap::new();
    let path = Path::new(dir).join(dbfilename);
    let Ok(bytes) = fs::read(&path) else {
        return out;
    };
    if bytes.len() < 9 || &bytes[0..5] != b"REDIS" {
        return out;
    }

    let mut pos = 9; // past "REDIS" + 4-digit version
    let mut pending_expiry_ms: Option<u64> = None;

    while pos < bytes.len() {
        let opcode = bytes[pos];
        match opcode {
            0xFF => break, // EOF
            0xFE => {
                // SELECTDB <length-encoded db number>
                pos += 1;
                let (_, np) = read_length(&bytes, pos);
                pos = np;
            }
            0xFB => {
                // RESIZEDB <hash size> <expire size>
                pos += 1;
                let (_, np) = read_length(&bytes, pos);
                let (_, np2) = read_length(&bytes, np);
                pos = np2;
            }
            0xFA => {
                // AUX <key-string> <value-string>
                pos += 1;
                let (_, np) = read_string(&bytes, pos);
                let (_, np2) = read_string(&bytes, np);
                pos = np2;
            }
            0xFC => {
                // EXPIRETIME_MS <8 bytes little-endian ms>
                pos += 1;
                let ms = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                pending_expiry_ms = Some(ms);
                pos += 8;
            }
            0xFD => {
                // EXPIRETIME <4 bytes little-endian seconds>
                pos += 1;
                let secs = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap());
                pending_expiry_ms = Some(secs as u64 * 1000);
                pos += 4;
            }
            0x00 => {
                // String-type value: <key-string><value-string>
                pos += 1;
                let (key, np) = read_string(&bytes, pos);
                let (val, np2) = read_string(&bytes, np);
                pos = np2;

                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64;
                let expiry = pending_expiry_ms.take();
                // Keys that already expired are not loaded at all.
                if expiry.map_or(true, |ms| ms > now_ms) {
                    out.insert(
                        String::from_utf8_lossy(&key).into_owned(),
                        Entry {
                            value: Value::Str(val),
                            expires_at: expiry
                                .map(|ms| Instant::now() + Duration::from_millis(ms - now_ms)),
                            version: next_version(),
                        },
                    );
                }
            }
            _ => {
                // Unsupported value type (list/hash/set/zset-native encodings,
                // or an LZF-compressed string). We don't know its length
                // without fully supporting its format, so stop parsing
                // further rather than risk reading garbage.
                break;
            }
        }
    }

    out
}

/// Returns (value, new_pos) for a length-encoded, possibly integer-encoded
/// RDB string starting at `pos`.
fn read_string(bytes: &[u8], pos: usize) -> (Vec<u8>, usize) {
    let first = bytes[pos];
    let top_bits = first >> 6;
    if top_bits == 0b11 {
        // Special encoding: integer or LZF. We only support integers.
        let enc_type = first & 0x3F;
        return match enc_type {
            0 => {
                let v = bytes[pos + 1] as i8;
                (v.to_string().into_bytes(), pos + 2)
            }
            1 => {
                let v = i16::from_le_bytes(bytes[pos + 1..pos + 3].try_into().unwrap());
                (v.to_string().into_bytes(), pos + 3)
            }
            2 => {
                let v = i32::from_le_bytes(bytes[pos + 1..pos + 5].try_into().unwrap());
                (v.to_string().into_bytes(), pos + 5)
            }
            _ => (Vec::new(), pos + 1), // LZF compressed — unsupported, bail safely
        };
    }
    let (len, new_pos) = read_length(bytes, pos);
    let len = len as usize;
    (bytes[new_pos..new_pos + len].to_vec(), new_pos + len)
}

/// Returns (length, new_pos) per the RDB length-encoding spec.
fn read_length(bytes: &[u8], pos: usize) -> (u64, usize) {
    let first = bytes[pos];
    match first >> 6 {
        0b00 => ((first & 0x3F) as u64, pos + 1),
        0b01 => {
            let len = (((first & 0x3F) as u64) << 8) | bytes[pos + 1] as u64;
            (len, pos + 2)
        }
        0b10 => {
            if first == 0x80 {
                let len = u32::from_be_bytes(bytes[pos + 1..pos + 5].try_into().unwrap()) as u64;
                (len, pos + 5)
            } else {
                // 0x81: 64-bit length (rare; included for completeness)
                let len = u64::from_be_bytes(bytes[pos + 1..pos + 9].try_into().unwrap());
                (len, pos + 9)
            }
        }
        _ => ((first & 0x3F) as u64, pos + 1), // shouldn't be reached for plain lengths
    }
}
