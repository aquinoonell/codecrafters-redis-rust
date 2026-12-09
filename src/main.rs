#![allow(unused_imports)]
use bytes::buf;
use core::slice;
use std::collections::HashMap;
use std::result::Result::Ok;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

struct Entry {
    value: Value,
    expires_at: Option<Instant>,
}

enum Value {
    Str(String),
    List(Vec<String>),
}

type Db = Arc<Mutex<HashMap<String, Entry>>>;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();
    let db: Db = Arc::new(Mutex::new(HashMap::new()));

    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                println!("New connection accepted");
                let db = Arc::clone(&db);
                tokio::spawn(async move {
                    if let Err(e) = handle(stream, db).await {
                        eprintln!("connection error: {e}");
                    }
                });
            }
            Err(e) => {
                println!("Error: {}", e);
            }
        }
    }
}

async fn handle(stream: TcpStream, db: Db) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    while let Some(args) = read_command(&mut reader).await? {
        let response = match args[0].to_uppercase().as_str() {
            "PING" => b"+PONG\r\n".to_vec(),
            "ECHO" => format!("${}\r\n{}\r\n", args[1].len(), args[1]).into_bytes(),
            //"SET" => {
            //db.lock().unwrap().insert(args[1].clone(), args[2].clone());
            //b"+OK\r\n".to_vec()
            //}
            "SET" => {
                let mut expires_at = None;
                // Parse optional: PX in Milliseconds

                if args.len() >= 5 && args[3].eq_ignore_ascii_case("PX") {
                    let ms: u64 = args[4]
                        .parse()
                        .map_err(|_| invalid("Invalud expire time"))?;
                    expires_at = Some(Instant::now() + Duration::from_millis(ms));
                }
                db.lock().unwrap().insert(
                    args[1].clone(),
                    Entry {
                        value: Value::Str(args[2].clone()),
                        expires_at,
                    },
                );
                b"+OK\r\n".to_vec()
            }
            //"GET" => match db.lock().unwrap().get(&args[1]) {
            //Some(v) => format!("${}\r\n{}\r\n", v.len(), v).into_bytes(),
            //None => b"-1\r\n".to_vec(),
            //},
            "GET" => {
                let mut map = db.lock().unwrap();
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
                    }) => format!("${}\r\n{}\r\n", s.len(), s).into_bytes(),
                    Some(_) => {
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                            .to_vec()
                    }
                    None => b"$-1\r\n".to_vec(),
                }
            }
            "RPUSH" => {
                let mut map = db.lock().unwrap();
                let entry = map.entry(args[1].clone()).or_insert_with(|| Entry {
                    value: Value::List(Vec::new()),
                    expires_at: None,
                });
                match &mut entry.value {
                    Value::List(list) => {
                        list.extend(args[2..].iter().cloned());
                        format!(":{}\r\n", list.len()).into_bytes()
                    }
                    _ => b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                        .to_vec(),
                }
            }
            "LRANGE" => {
                let start: i64 = args[2].parse().map_err(|_| invalid("not an integer"))?;
                let stop: i64 = args[3].parse().map_err(|_| invalid("not an integer"))?;

                let map = db.lock().unwrap();
                match map.get(&args[1]) {
                    None => b"*0\r\n".to_vec(),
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
                            b"*0\r\n".to_vec()
                        } else {
                            let slice = &list[start as usize..=stop as usize];
                            let mut out = format!("*{}\r\n", slice.len()).into_bytes();
                            for item in slice {
                                out.extend(format!("${}\r\n{}\r\n", item.len(), item).into_bytes());
                            }
                            out
                        }
                    }
                    Some(_) => {
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                            .to_vec()
                    }
                }
            }
            _ => b"-ERR unknown command\r\n".to_vec(),
        };
        reader.get_mut().write_all(&response).await?;
    }
    Ok(())
}

// Parses one RESP array of bulk strings, e.g. *\r\n$4\r\nECHO\r\nthey\r\n
// Returns Ok(None) if the client closed the connection
async fn read_command(reader: &mut BufReader<TcpStream>) -> std::io::Result<Option<Vec<String>>> {
    let mut line = String::new();
    if reader.read_line(&mut line).await? == 0 {
        return Ok(None);
    }
    let count: usize = line
        .trim_end()
        .strip_prefix('*')
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| invalid("expected array"))?;

    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        line.clear();
        reader.read_line(&mut line).await?;
        let len: usize = line
            .trim_end()
            .strip_prefix("$")
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| invalid("expected bulk string"))?;

        let mut buf = vec![0u8; len + 2];
        reader.read_exact(&mut buf).await?;
        buf.truncate(len);
        args.push(String::from_utf8(buf).map_err(|_| invalid("not urf-8"))?);
    }
    Ok(Some(args))
}

fn invalid(msg: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg.to_string())
}
