//! Shared server state and the path every ordinary command goes through.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc::UnboundedSender, watch};

use crate::aof::Aof;
use crate::auth::Acl;
use crate::blocking::Waiters;
use crate::commands;
use crate::config::Config;
use crate::db::{new_db, purge_if_expired, Db};
use crate::protocol::{array_of_bulk, bulk, error, integer};

pub type Outbox = UnboundedSender<Vec<u8>>;

pub struct Replica {
    pub tx: Outbox,
    pub acked: u64,
}

/// Everything behind the one global lock. Holding it while a command runs
/// gives Redis's one-command-at-a-time behaviour, makes EXEC atomic, and keeps
/// the AOF and replication stream in execution order. Never held across await.
pub struct State {
    pub aof: Option<Aof>,
    pub acl: Acl,
    /// channel -> (connection id -> outbox)
    pub channels: HashMap<String, HashMap<u64, Outbox>>,
    /// connection id -> replica
    pub replicas: HashMap<u64, Replica>,
    /// Bytes sent down the replication stream.
    pub offset: u64,
    /// Offset just after the most recent write (what WAIT waits for).
    pub write_offset: u64,
}

pub struct Server {
    pub config: Config,
    pub db: Db,
    pub waiters: Arc<Waiters>,
    pub replid: String,
    /// Signalled whenever a replica ACKs.
    pub acks: watch::Sender<()>,
    state: Mutex<State>,
}

impl State {
    /// Sends raw command bytes to every replica.
    pub fn feed_replicas(&mut self, args: &[String]) {
        let bytes = array_of_bulk(args);
        self.offset += bytes.len() as u64;
        self.replicas.retain(|_, r| r.tx.send(bytes.clone()).is_ok());
    }
}

fn make_replid() -> String {
    use sha2::{Digest, Sha256};
    let seed = format!("{:?}{}", SystemTime::now().duration_since(UNIX_EPOCH), std::process::id());
    Sha256::digest(seed).iter().take(20).map(|b| format!("{b:02x}")).collect()
}

impl Server {
    pub fn new(config: Config) -> Server {
        let acl = Acl::new(config.requirepass.as_deref());
        Server {
            config,
            db: new_db(),
            waiters: Waiters::new(),
            replid: make_replid(),
            acks: watch::channel(()).0,
            state: Mutex::new(State {
                aof: None,
                acl,
                channels: HashMap::new(),
                replicas: HashMap::new(),
                offset: 0,
                write_offset: 0,
            }),
        }
    }

    pub fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Lazily drops expired keys among the command's arguments.
    pub fn purge(&self, args: &[String]) {
        let mut map = self.db.lock().unwrap();
        for a in args.iter().skip(1) {
            purge_if_expired(&mut map, a);
        }
    }

    /// Records a successful write in the AOF and replication stream.
    pub fn record_write(&self, state: &mut State, args: &[String]) {
        if let Some(aof) = &mut state.aof {
            if let Err(e) = aof.append(args) {
                eprintln!("AOF write failed: {e}");
            }
        }
        if self.config.replicaof.is_none() {
            state.feed_replicas(args);
            state.write_offset = state.offset;
        }
    }

    pub fn run(&self, state: &mut State, args: &[String]) -> Vec<u8> {
        let name = args[0].to_uppercase();
        self.purge(args);
        match name.as_str() {
            "INFO" => self.info(state),
            "CONFIG" => self.config_get(args),
            "ACL" => state.acl.command(args),
            "COMMAND" => array_of_bulk(&[]),
            "WAIT" => integer(state.replicas.len()),
            "PUBLISH" if args.len() == 3 => {
                let message = array_of_bulk(&["message".into(), args[1].clone(), args[2].clone()]);
                let subs = state.channels.get(&args[1]);
                integer(subs.map_or(0, |s| {
                    s.values().filter(|tx| tx.send(message.clone()).is_ok()).count()
                }))
            }
            "PUBLISH" => error("ERR wrong number of arguments for 'publish' command"),
            _ => {
                let reply = commands::execute(args, &self.db, &self.waiters);
                if reply.first() != Some(&b'-') {
                    if commands::is_write(&name) {
                        let logged = rewrite(&name, args, &reply);
                        self.record_write(state, &logged);
                    } else if name == "BLPOP" && reply.starts_with(b"*2") {
                        self.record_write(state, &["LPOP".into(), args[1].clone()]);
                    }
                }
                reply
            }
        }
    }

    fn info(&self, state: &State) -> Vec<u8> {
        let role = if self.config.replicaof.is_some() { "slave" } else { "master" };
        bulk(&format!(
            "# Replication\r\nrole:{role}\r\nconnected_slaves:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\n",
            state.replicas.len(),
            self.replid,
            state.offset,
        ))
    }

    fn config_get(&self, args: &[String]) -> Vec<u8> {
        if args.len() != 3 || !args[1].eq_ignore_ascii_case("GET") {
            return error("ERR only CONFIG GET <parameter> is supported");
        }
        let c = &self.config;
        let name = args[2].to_lowercase();
        let value = match name.as_str() {
            "dir" => c.dir.clone(),
            "dbfilename" => c.dbfilename.clone(),
            "appendonly" => if c.appendonly { "yes" } else { "no" }.into(),
            "appenddirname" => c.appenddirname.clone(),
            "appendfilename" => c.appendfilename.clone(),
            "appendfsync" => c.appendfsync.clone(),
            "port" => c.port.to_string(),
            _ => return array_of_bulk(&[]),
        };
        array_of_bulk(&[name, value])
    }
}

/// Makes non-deterministic commands replay identically elsewhere.
fn rewrite(name: &str, args: &[String], reply: &[u8]) -> Vec<String> {
    let mut out = args.to_vec();
    if name == "XADD" {
        // Reply is "$<len>\r\n<id>\r\n": log the generated ID, not "*".
        if let Some(id) = std::str::from_utf8(reply).ok().and_then(|r| r.split("\r\n").nth(1)) {
            out[2] = id.to_string();
        }
    } else if name == "SET" && args.len() >= 5 {
        let unit = match args[3].to_uppercase().as_str() {
            "PX" => 1,
            "EX" => 1000,
            _ => return out,
        };
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        out[3] = "PXAT".into();
        out[4] = now.saturating_add(args[4].parse::<u64>().unwrap_or(0).saturating_mul(unit)).to_string();
    }
    out
}
