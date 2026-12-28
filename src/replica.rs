//! The replica side: handshake with the master, then apply its stream.

use std::io::Write;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::protocol::{array_of_bulk, invalid, read_command};
use crate::rdb;
use crate::server::Server;

pub async fn run(server: &Server, host: &str, port: u16) -> std::io::Result<()> {
    let mut master = BufReader::new(TcpStream::connect((host, port)).await?);
    let own_port = server.config.port.to_string();

    let steps: [&[&str]; 4] = [
        &["PING"],
        &["REPLCONF", "listening-port", &own_port],
        &["REPLCONF", "capa", "psync2"],
        &["PSYNC", "?", "-1"],
    ];
    let mut line = String::new();
    for step in steps {
        let cmd: Vec<String> = step.iter().map(|s| s.to_string()).collect();
        master.get_mut().write_all(&array_of_bulk(&cmd)).await?;
        line.clear();
        master.read_line(&mut line).await?;
        if !line.starts_with('+') {
            return Err(invalid(&format!("handshake failed: {}", line.trim_end())));
        }
    }

    // $<len>\r\n<rdb bytes>, with no trailing CRLF
    line.clear();
    master.read_line(&mut line).await?;
    let len: usize = line
        .trim_end()
        .strip_prefix('$')
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| invalid("expected RDB"))?;
    let mut snapshot = vec![0; len];
    master.read_exact(&mut snapshot).await?;
    load_snapshot(server, &snapshot)?;

    let mut offset = 0u64;
    while let Some(args) = read_command(&mut master).await? {
        if args.is_empty() {
            continue;
        }
        let size = array_of_bulk(&args).len() as u64;
        match args[0].to_uppercase().as_str() {
            "REPLCONF" => {
                // GETACK: report bytes processed *before* this command.
                let ack = ["REPLCONF".into(), "ACK".into(), offset.to_string()];
                master.get_mut().write_all(&array_of_bulk(&ack)).await?;
            }
            "PING" => {}
            _ => {
                let mut state = server.lock();
                server.run(&mut state, &args); // no reply to the master
            }
        }
        offset += size;
        server.lock().offset = offset;
    }
    Ok(())
}

fn load_snapshot(server: &Server, bytes: &[u8]) -> std::io::Result<()> {
    let dir = std::env::temp_dir();
    let name = format!("replica-{}-{}.rdb", std::process::id(), server.config.port);
    std::fs::File::create(dir.join(&name))?.write_all(bytes)?;
    let loaded = rdb::load_rdb(&dir.display().to_string(), &name);
    *server.db.lock().unwrap() = loaded;
    std::fs::remove_file(dir.join(name))
}
