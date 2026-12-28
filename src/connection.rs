//! One client connection: auth, transactions, pub/sub, blocking commands
//! and the master side of replication.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::{timeout_at, Instant};

use crate::commands::{self, XRead};
use crate::db::snapshot;
use crate::protocol::{self, array_of_bulk, error, integer, null_array, simple, Resp};
use crate::server::{Outbox, Replica, Server};

struct Conn {
    id: u64,
    tx: Outbox,
    authenticated: bool,
    queue: Option<Vec<Vec<String>>>, // Some while inside MULTI
    dirty: bool,
    watched: Vec<(String, (bool, u64))>,
    channels: HashSet<String>,
}

pub async fn handle(stream: TcpStream, server: Arc<Server>, id: u64) -> std::io::Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    // All output goes through one channel so that pub/sub messages and
    // replication traffic can be pushed to this socket at any time.
    let (tx, mut rx) = unbounded_channel::<Vec<u8>>();
    let writer = tokio::spawn(async move {
        while let Some(bytes) = rx.recv().await {
            if write_half.write_all(&bytes).await.is_err() {
                break;
            }
        }
    });

    let authenticated = server.lock().acl.nopass();
    let mut conn = Conn {
        id,
        tx,
        authenticated,
        queue: None,
        dirty: false,
        watched: Vec::new(),
        channels: HashSet::new(),
    };

    let result = loop {
        match protocol::read_command(&mut reader).await {
            Ok(Some(args)) if args.is_empty() => {}
            Ok(Some(args)) => {
                if let Some(reply) = conn.dispatch(&server, args).await {
                    if conn.tx.send(reply).is_err() {
                        break Ok(());
                    }
                }
            }
            Ok(None) => break Ok(()),
            Err(e) => break Err(e),
        }
    };

    {
        let mut state = server.lock();
        state.replicas.remove(&id);
        for name in &conn.channels {
            if let Some(subs) = state.channels.get_mut(name) {
                subs.remove(&id);
            }
        }
    }
    drop(conn);
    let _ = writer.await;
    result
}

impl Conn {
    /// Returns the reply, or None if nothing should be sent (or it was
    /// already sent).
    async fn dispatch(&mut self, server: &Server, args: Vec<String>) -> Option<Vec<u8>> {
        let name = args[0].to_uppercase();

        if name == "AUTH" {
            return Some(if server.lock().acl.check(&args) {
                self.authenticated = true;
                simple("OK")
            } else {
                error("WRONGPASS invalid username-password pair or user is disabled.")
            });
        }
        if !self.authenticated {
            return Some(error("NOAUTH Authentication required."));
        }

        if !self.channels.is_empty() {
            match name.as_str() {
                "SUBSCRIBE" | "UNSUBSCRIBE" | "QUIT" => {}
                "PING" => return Some(array_of_bulk(&["pong".into(), String::new()])),
                _ => {
                    return Some(error(&format!(
                        "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
                        name.to_lowercase()
                    )))
                }
            }
        }

        if self.queue.is_some() && !matches!(name.as_str(), "MULTI" | "EXEC" | "DISCARD" | "WATCH") {
            return Some(if commands::is_known_command(&name) {
                self.queue.as_mut()?.push(args);
                simple("QUEUED")
            } else {
                self.dirty = true;
                error(&format!("ERR unknown command '{}'", args[0]))
            });
        }

        Some(match name.as_str() {
            "MULTI" if self.queue.is_some() => error("ERR MULTI calls can not be nested"),
            "MULTI" => {
                self.queue = Some(Vec::new());
                self.dirty = false;
                simple("OK")
            }
            "DISCARD" => match self.queue.take() {
                Some(_) => {
                    self.watched.clear();
                    simple("OK")
                }
                None => error("ERR DISCARD without MULTI"),
            },
            "EXEC" => self.exec(server),
            "WATCH" if self.queue.is_some() => error("ERR WATCH inside MULTI is not allowed"),
            "WATCH" if args.len() < 2 => error("ERR wrong number of arguments for 'watch' command"),
            "WATCH" => {
                let _state = server.lock();
                server.purge(&args);
                let map = server.db.lock().unwrap();
                for key in &args[1..] {
                    self.watched.push((key.clone(), snapshot(&map, key)));
                }
                simple("OK")
            }
            "UNWATCH" => {
                self.watched.clear();
                simple("OK")
            }
            "SUBSCRIBE" | "UNSUBSCRIBE" => {
                self.subscription(server, &name, &args[1..]);
                return None;
            }
            "BLPOP" if args.len() == 3 => self.blpop(server, args).await,
            "XREAD" => self.xread(server, args).await,
            "WAIT" => wait(server, &args).await,
            "REPLCONF" => return replconf(server, self.id, &args),
            "PSYNC" => {
                self.psync(server);
                return None;
            }
            "QUIT" => simple("OK"),
            _ => {
                let mut state = server.lock();
                server.run(&mut state, &args)
            }
        })
    }

    fn exec(&mut self, server: &Server) -> Vec<u8> {
        let Some(queued) = self.queue.take() else {
            return error("ERR EXEC without MULTI");
        };
        let watched = std::mem::take(&mut self.watched);
        if self.dirty {
            return error("EXECABORT Transaction discarded because of previous errors.");
        }
        let mut state = server.lock();
        {
            let mut map = server.db.lock().unwrap();
            for (key, seen) in &watched {
                crate::db::purge_if_expired(&mut map, key);
                if snapshot(&map, key) != *seen {
                    return null_array();
                }
            }
        }
        let replies = queued.iter().map(|c| Resp::Raw(server.run(&mut state, c))).collect();
        Resp::Array(replies).encode()
    }

    fn subscription(&mut self, server: &Server, name: &str, requested: &[String]) {
        let subscribing = name == "SUBSCRIBE";
        let mut names = requested.to_vec();
        if names.is_empty() {
            if subscribing {
                let _ = self.tx.send(error("ERR wrong number of arguments for 'subscribe' command"));
                return;
            }
            names = self.channels.iter().cloned().collect();
        }
        let kind = name.to_lowercase();
        let reply = |channel: Resp, count: usize| {
            Resp::Array(vec![Resp::Bulk(kind.clone()), channel, Resp::Integer(count as i64)]).encode()
        };
        if names.is_empty() {
            let _ = self.tx.send(reply(Resp::NullBulk, 0));
        }
        let mut state = server.lock();
        for channel in names {
            if subscribing {
                self.channels.insert(channel.clone());
                state.channels.entry(channel.clone()).or_default().insert(self.id, self.tx.clone());
            } else {
                self.channels.remove(&channel);
                if let Some(subs) = state.channels.get_mut(&channel) {
                    subs.remove(&self.id);
                }
            }
            let _ = self.tx.send(reply(Resp::Bulk(channel), self.channels.len()));
        }
    }

    async fn blpop(&mut self, server: &Server, args: Vec<String>) -> Vec<u8> {
        let Ok(timeout) = args[2].parse::<f64>() else {
            return error("ERR timeout is not a float or out of range");
        };
        if !(0.0..=1e9).contains(&timeout) {
            return error("ERR timeout is negative or out of range");
        }
        let key = &args[1];
        // Check and register under one lock so no push can slip between.
        let mut rx = {
            let mut state = server.lock();
            server.purge(&args);
            if commands::try_blpop_ready(key, &server.db) {
                return server.run(&mut state, &args);
            }
            server.waiters.register_list(key)
        };

        let value = if timeout == 0.0 {
            rx.await.ok()
        } else {
            match tokio::time::timeout(Duration::from_secs_f64(timeout), &mut rx).await {
                Ok(v) => v.ok(),
                Err(_) => {
                    rx.close();
                    rx.try_recv().ok() // a push may have just beaten the deadline
                }
            }
        };
        match value {
            Some(v) => {
                let mut state = server.lock();
                server.record_write(&mut state, &["LPOP".into(), key.clone()]);
                commands::blpop_reply(key, v)
            }
            None => null_array(),
        }
    }

    async fn xread(&mut self, server: &Server, args: Vec<String>) -> Vec<u8> {
        // Subscribe before the first check, so no XADD can be missed.
        let mut changed = server.waiters.watch_streams();
        let request = {
            let _state = server.lock();
            server.purge(&args);
            match XRead::parse(&args, &server.db) {
                Ok(r) => r,
                Err(e) => return e,
            }
        };
        let deadline = match request.block {
            Some(ms) if ms > 0 => Instant::now().checked_add(Duration::from_millis(ms)),
            _ => None,
        };
        loop {
            {
                let _state = server.lock();
                if let Some(reply) = request.poll(&server.db) {
                    return reply;
                }
            }
            if request.block.is_none() {
                return null_array();
            }
            match deadline {
                Some(d) => {
                    if timeout_at(d, changed.changed()).await.is_err() {
                        return null_array();
                    }
                }
                None => {
                    let _ = changed.changed().await;
                }
            }
        }
    }

    /// Full resync: reply, send a snapshot, then start streaming writes. Done
    /// under the lock so no write can fall between the two.
    fn psync(&mut self, server: &Server) {
        // The course only needs an empty RDB file here.
        let rdb = b"REDIS0011\xff\0\0\0\0\0\0\0\0";
        let mut state = server.lock();
        let _ = self.tx.send(simple(&format!("FULLRESYNC {} {}", server.replid, state.offset)));
        let mut payload = format!("${}\r\n", rdb.len()).into_bytes();
        payload.extend_from_slice(rdb); // no trailing CRLF
        let _ = self.tx.send(payload);
        let acked = 0;
        state.replicas.insert(self.id, Replica { tx: self.tx.clone(), acked });
    }
}

fn replconf(server: &Server, id: u64, args: &[String]) -> Option<Vec<u8>> {
    if args.len() == 3 && args[1].eq_ignore_ascii_case("ACK") {
        if let (Ok(n), Some(r)) = (args[2].parse(), server.lock().replicas.get_mut(&id)) {
            r.acked = n;
        }
        server.acks.send_replace(());
        return None; // ACKs get no reply
    }
    Some(simple("OK"))
}

async fn wait(server: &Server, args: &[String]) -> Vec<u8> {
    let parsed = match args {
        [_, n, ms] => n.parse::<usize>().ok().zip(ms.parse::<u64>().ok()),
        _ => None,
    };
    let Some((wanted, ms)) = parsed else {
        return error("ERR wrong arguments for 'wait' command");
    };

    let mut acks = server.acks.subscribe();
    let target = {
        let mut state = server.lock();
        let target = state.write_offset;
        if target == 0 {
            return integer(state.replicas.len());
        }
        if state.replicas.values().filter(|r| r.acked >= target).count() < wanted {
            state.feed_replicas(&["REPLCONF".into(), "GETACK".into(), "*".into()]);
        }
        target
    };

    let deadline = (ms > 0).then(|| Instant::now().checked_add(Duration::from_millis(ms))).flatten();
    loop {
        let count = server.lock().replicas.values().filter(|r| r.acked >= target).count();
        if count >= wanted {
            return integer(count);
        }
        match deadline {
            Some(d) => {
                if timeout_at(d, acks.changed()).await.is_err() {
                    return integer(count);
                }
            }
            None => {
                let _ = acks.changed().await;
            }
        }
    }
}
