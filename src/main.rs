mod aggregator;
mod hyperliquid;
mod models;
mod telegram;

use aggregator::SweepMap;
use futures_util::{SinkExt, StreamExt};
use hyperliquid::WalletCache;
use models::RadarSweepEvent;
use reqwest::Client;
use std::collections::HashMap;
use std::time::Duration;
use telegram::TelegramConfig;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::{accept_async, tungstenite::Message};

const LOCAL_WS_ADDR: &str = "127.0.0.1:8080";

async fn handle_ui_client(stream: TcpStream, mut rx: broadcast::Receiver<RadarSweepEvent>) {
    let Ok(ws_stream) = accept_async(stream).await else {
        return;
    };
    let (mut write, mut read) = ws_stream.split();

    loop {
        tokio::select! {
            result = rx.recv() => {
                match result {
                    Ok(event) => {
                        if let Ok(json) = serde_json::to_string(&event) {
                            if write.send(Message::Text(json.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            incoming = read.next() => {
                if matches!(incoming, None | Some(Err(_)) | Some(Ok(Message::Close(_)))) {
                    break;
                }
            }
        }
    }
}

async fn run_local_ws_server(tx: broadcast::Sender<RadarSweepEvent>) {
    let listener = TcpListener::bind(LOCAL_WS_ADDR)
        .await
        .expect("Failed to bind local WebSocket server on 127.0.0.1:8080");
    println!("Local Radar WebSocket server listening on ws://{LOCAL_WS_ADDR}");

    while let Ok((stream, _)) = listener.accept().await {
        let rx = tx.subscribe();
        tokio::spawn(handle_ui_client(stream, rx));
    }
}

#[tokio::main]
async fn main() {
    let _ = dotenvy::dotenv();

    let http = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("Failed to build HTTP client");

    let tg = TelegramConfig::from_env();
    if let Some(tg_cfg) = &tg {
        println!("Telegram alerts enabled.");
        telegram::send_alert(
            &http,
            tg_cfg,
            "🟢 HL-Radar Engine Online — Listening to Hyperliquid Mainnet...",
        )
        .await;
    } else {
        println!("TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set; printing flushed sweeps to stdout only.");
    }

    let (tx, _rx) = broadcast::channel::<RadarSweepEvent>(256);
    tokio::spawn(run_local_ws_server(tx.clone()));

    let mut recent_lookups: WalletCache = HashMap::new();
    let mut sweeps: SweepMap = HashMap::new();

    loop {
        println!("Connecting to Hyperliquid Mainnet...");
        if let Err(reason) =
            hyperliquid::run_session(&http, tg.as_ref(), &tx, &mut recent_lookups, &mut sweeps).await
        {
            eprintln!("Session ended ({reason}). Reconnecting in 1s...");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}