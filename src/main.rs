mod blocking;
mod commands;
mod db;
mod protocol;

use std::sync::Arc;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::blocking::Waiters;
use crate::db::{new_db, snapshot, Db};
use crate::protocol::{error, simple, Resp};

fn parse_port() -> u16 {
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        if args[i] == "--port" {
            if let Some(port_str) = args.get(i + 1) {
                if let Ok(port) = port_str.parse::<u16>() {
                    return port;
                }
            }
        }
        i += 1;
    }
    6379
}

#[tokio::main]
async fn main() {
    let port = parse_port();
    let addr = format!("127.0.0.1:{port}");
    let listener = TcpListener::bind(&addr).await.unwrap();
    println!("Listening on {addr}");
    let db: Db = new_db();
    let waiters = Waiters::new();

    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                println!("New connection accepted");
                let db = Arc::clone(&db);
                let waiters = Arc::clone(&waiters);
                tokio::spawn(async move {
                    if let Err(e) = handle(stream, db, waiters).await {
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

/// Per-connection transaction state. MULTI/EXEC/DISCARD/WATCH/UNWATCH are
/// NOT dispatched through commands::execute because they mutate THIS
/// connection's state rather than the shared database.
#[derive(Default)]
struct ConnState {
    in_multi: bool,
    dirty: bool,
    queue: Vec<Vec<String>>,
    // (key, existed_at_watch_time, version_at_watch_time)
    watched: Vec<(String, bool, u64)>,
}

impl ConnState {
    fn reset_transaction(&mut self) {
        self.in_multi = false;
        self.dirty = false;
        self.queue.clear();
    }

    fn unwatch_all(&mut self) {
        self.watched.clear();
    }
}

async fn handle(stream: TcpStream, db: Db, waiters: Arc<Waiters>) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    let mut state = ConnState::default();

    while let Some(args) = protocol::read_command(&mut reader).await? {
        let Some(name_raw) = args.first() else {
            reader.get_mut().write_all(&error("ERR empty command")).await?;
            continue;
        };
        let name = name_raw.to_uppercase();

        // Inside MULTI, everything except these five gets queued.
        if state.in_multi && !matches!(name.as_str(), "MULTI" | "EXEC" | "DISCARD" | "WATCH" | "UNWATCH") {
            if commands::is_known_command(&name) {
                state.queue.push(args);
                reader.get_mut().write_all(&simple("QUEUED")).await?;
            } else {
                state.dirty = true;
                reader
                    .get_mut()
                    .write_all(&error(&format!("ERR unknown command `{}`", name_raw)))
                    .await?;
            }
            continue;
        }

        let response: Vec<u8> = match name.as_str() {
            "MULTI" => {
                if state.in_multi {
                    error("ERR MULTI calls can not be nested")
                } else {
                    state.in_multi = true;
                    state.dirty = false;
                    state.queue.clear();
                    simple("OK")
                }
            }
            "DISCARD" => {
                if !state.in_multi {
                    error("ERR DISCARD without MULTI")
                } else {
                    state.reset_transaction();
                    state.unwatch_all();
                    simple("OK")
                }
            }
            "WATCH" => {
                if state.in_multi {
                    error("ERR WATCH inside MULTI is not allowed")
                } else if args.len() < 2 {
                    error("ERR wrong number of arguments for 'watch' command")
                } else {
                    let map = db.lock().unwrap();
                    for key in &args[1..] {
                        let (exists, version) = snapshot(&map, key);
                        state.watched.push((key.clone(), exists, version));
                    }
                    simple("OK")
                }
            }
            "UNWATCH" => {
                state.unwatch_all();
                simple("OK")
            }
            "EXEC" => {
                if !state.in_multi {
                    error("ERR EXEC without MULTI")
                } else if state.dirty {
                    state.reset_transaction();
                    state.unwatch_all();
                    error("EXECABORT Transaction discarded because of previous errors.")
                } else {
                    let aborted = {
                        let map = db.lock().unwrap();
                        state
                            .watched
                            .iter()
                            .any(|(key, exists, version)| snapshot(&map, key) != (*exists, *version))
                    };
                    let queued = std::mem::take(&mut state.queue);
                    state.reset_transaction();
                    state.unwatch_all();

                    if aborted {
                        Resp::NullArray.encode()
                    } else {
                        let mut results = Vec::with_capacity(queued.len());
                        for cmd in &queued {
                            let raw = commands::execute(cmd, &db, &waiters).await;
                            results.push(Resp::Raw(raw));
                        }
                        Resp::Array(results).encode()
                    }
                }
            }
            _ => commands::execute(&args, &db, &waiters).await,
        };

        reader.get_mut().write_all(&response).await?;
    }
    Ok(())
}
