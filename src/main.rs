mod aof;
mod auth;
mod bitmap;
mod blocking;
mod commands;
mod config;
mod connection;
mod db;
mod geo;
mod protocol;
mod rdb;
mod replica;
mod server;
mod zset;

use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

use crate::aof::Aof;
use crate::config::Config;
use crate::server::Server;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = Config::parse();
    let server = Arc::new(Server::new(config.clone()));

    // Restore data before accepting clients.
    if config.appendonly {
        let (aof, commands) = Aof::open(&config).await?;
        let mut state = server.lock();
        for args in &commands {
            if !args.is_empty() {
                server.run(&mut state, args); // state.aof is still None
            }
        }
        state.aof = Some(aof);
    } else {
        *server.db.lock().unwrap() = rdb::load_rdb(&config.dir, &config.dbfilename);
    }

    let listener = TcpListener::bind(("127.0.0.1", config.port)).await?;
    println!("Listening on 127.0.0.1:{}", config.port);

    if let Some((host, port)) = config.replicaof.clone() {
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            if let Err(e) = replica::run(&server, &host, port).await {
                eprintln!("replication error: {e}");
            }
        });
    }

    if config.appendonly && config.appendfsync == "everysec" {
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if let Some(aof) = &mut server.lock().aof {
                    aof.sync_if_dirty();
                }
            }
        });
    }

    let mut next_id = 0;
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                next_id += 1;
                let server = Arc::clone(&server);
                tokio::spawn(async move {
                    if let Err(e) = connection::handle(stream, server, next_id).await {
                        eprintln!("connection error: {e}");
                    }
                });
            }
            Err(e) => eprintln!("accept error: {e}"),
        }
    }
}
