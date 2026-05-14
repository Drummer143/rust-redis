use std::{net::SocketAddr, sync::Arc};

use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}, sync::{Mutex}};

use crate::{command_handlers::{handle_decr, handle_incr}, types::DB};

mod command_handlers;
mod types;

async fn handle_client(mut stream: TcpStream, socket: SocketAddr, map: Arc<Mutex<DB>>) {
    let mut buffer = [0; 1024];

    println!("Client connected: {}", socket);

    loop {
        let n = match stream.read(&mut buffer).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break,
        };

        let raw = String::from_utf8_lossy(&buffer[..n]).to_string();
        println!("From {}: {:?}", socket, raw);

        // Parse RESP command
        let response = parse_and_respond(&raw, &map).await;
        if stream.write_all(&response).await.is_err() {
            break;
        }
    }

    println!("Client disconnected: {}", socket);
}

async fn parse_and_respond(input: &str, map: &Arc<Mutex<DB>>) -> Vec<u8> {
    let lines: Vec<&str> = input.split("\r\n").collect();

    // Simple RESP parser: find command name
    let command = if lines.first().map_or(false, |l| l.starts_with('*')) {
        // RESP array format: *N\r\n$len\r\nCOMMAND\r\n...
        lines.get(2).map(|s| s.to_uppercase())
    } else {
        // Inline command
        lines.first().map(|s| s.trim().to_uppercase())
    };

    match command.as_deref() {
        Some("PING") => "+PONG\r\n".as_bytes().to_vec(),
        Some("INCR") => {
            let key = lines.get(4).map(|s| s.to_string()).unwrap_or_default();
            let result = handle_incr(map, key).await;
            format!(":{}\r\n", result).as_bytes().to_vec()
        }
        Some("DECR") => {
            let key = lines.get(4).map(|s| s.to_string()).unwrap_or_default();
            let result = handle_decr(map, key).await;
            format!(":{}\r\n", result).as_bytes().to_vec()
        }
        _ => "-ERR unknown command\r\n".as_bytes().to_vec(),
    }
}

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    println!("Server listening on 127.0.0.1:6379");

    let map = Arc::new(Mutex::new(DB::new()));

    loop {
        let result = listener.accept().await;

        match result {
            Ok((stream, sock)) => {
                let map_clone = map.clone();
                tokio::spawn(async move {
                    handle_client(stream, sock, map_clone).await;
                });
            }
            Err(e) => {
                eprintln!("Failed to accept connection: {}", e);
                continue;
            }
        }
    }
}
