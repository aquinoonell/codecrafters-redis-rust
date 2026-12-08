#![allow(unused_imports)]
use bytes::buf;
use std::collections::HashMap;
use std::result::Result::Ok;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

type Db = Arc<Mutex<HashMap<String, String>>>;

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
            "SET" => {
                db.lock().unwrap().insert(args[1].clone(), args[2].clone());
                b"+OK\r\n".to_vec()
            }
            "GET" => match db.lock().unwrap().get(&args[1]) {
                Some(v) => format!("${}\r\n{}\r\n", v.len(), v).into_bytes(),
                None => b"-1\r\n".to_vec(),
            },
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
