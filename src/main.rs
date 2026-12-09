mod commands;
mod db;
mod protocol;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::db::Db;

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
    while let Some(args) = protocol::read_command(&mut reader).await? {
        let response = commands::execute(&args, &db);
        reader.get_mut().write_all(&response).await?;
    }
    Ok(())
}
