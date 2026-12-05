use crate::aggregator::{self, SweepMap};
use crate::models::{
    format_price, ClearinghouseRequest, ClearinghouseState, EnrichedWalletInfo, RadarSweepEvent,
    Trade, WsMessage,
};
use crate::telegram::TelegramConfig;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::json;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const WS_URL: &str = "wss://api.hyperliquid.xyz/ws";
const INFO_URL: &str = "https://api.hyperliquid.xyz/info";
const COINS: [&str; 4] = ["BTC", "ETH", "SOL", "HYPE"];
const WHALE_THRESHOLD_USD: f64 = 50_000.0;
const ENRICH_THRESHOLD_USD: f64 = 50_000.0;
const SWEEP_POLL_INTERVAL: Duration = Duration::from_millis(250);
const WALLET_CACHE_TTL: Duration = Duration::from_secs(30);

pub type WalletCache = HashMap<String, (Instant, Option<EnrichedWalletInfo>)>;

async fn fetch_wallet_state(http: &Client, wallet: &str) -> Result<ClearinghouseState, reqwest::Error> {
    let payload = ClearinghouseRequest {
        req_type: "clearinghouseState",
        user: wallet,
    };

    http.post(INFO_URL)
        .json(&payload)
        .send()
        .await?
        .error_for_status()?
        .json::<ClearinghouseState>()
        .await
}

async fn enrich_wallet(http: &Client, wallet: &str, coin_hint: &str) -> Option<EnrichedWalletInfo> {
    match fetch_wallet_state(http, wallet).await {
        Ok(state) => {
            let acct_val: f64 = state.margin_summary.account_value.parse().unwrap_or(0.0);
            let total_notional: f64 = state.margin_summary.total_ntl_pos.parse().unwrap_or(0.0);
            let effective_lev = if acct_val > 0.0 {
                total_notional / acct_val
            } else {
                0.0
            };

            let coin_pos = state
                .asset_positions
                .iter()
                .find(|p| p.position.coin.eq_ignore_ascii_case(coin_hint))
                .map(|p| {
                    format!(
                        "{} {} ({} {}x)",
                        p.position.szi,
                        p.position.coin,
                        p.position.leverage.lev_type,
                        p.position.leverage.value
                    )
                })
                .unwrap_or_else(|| "flat/closed".to_string());

            println!(
                "   ↳ Taker {wallet} | Equity: ${acct_val:.0} | Notional: ${total_notional:.0} ({effective_lev:.1}x eff) | {coin_hint}: {coin_pos}"
            );

            Some(EnrichedWalletInfo {
                acct_val,
                total_notional,
                effective_lev,
                coin_pos,
            })
        }
        Err(err) => {
            eprintln!("   ↳ Wallet lookup failed for {wallet}: {err}");
            None
        }
    }
}

pub async fn run_session(
    http: &Client,
    tg: Option<&TelegramConfig>,
    tx: &broadcast::Sender<RadarSweepEvent>,
    recent_lookups: &mut WalletCache,
    sweeps: &mut SweepMap,
) -> Result<(), String> {
    let (ws_stream, _) = connect_async(WS_URL)
        .await
        .map_err(|e| format!("WebSocket connect error: {e}"))?;

    println!("Connected to Hyperliquid Mainnet.");
    let (mut write, mut read) = ws_stream.split();

    for coin in COINS {
        let sub = json!({
            "method": "subscribe",
            "subscription": { "type": "trades", "coin": coin }
        });
        write
            .send(Message::Text(sub.to_string().into()))
            .await
            .map_err(|e| format!("Subscribe send error ({coin}): {e}"))?;
    }

    let ping_handle = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(20)).await;
            let ping = json!({ "method": "ping" });
            if write
                .send(Message::Text(ping.to_string().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    let mut sweep_tick = tokio::time::interval(SWEEP_POLL_INTERVAL);
    sweep_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = sweep_tick.tick() => {
                aggregator::flush_expired(http, tg, tx, sweeps, Instant::now()).await;
            }
            maybe_frame = read.next() => {
                let Some(frame) = maybe_frame else {
                    ping_handle.abort();
                    return Err("WebSocket stream closed by remote peer".to_string());
                };

                let msg = match frame {
                    Ok(m) => m,
                    Err(e) => {
                        ping_handle.abort();
                        return Err(format!("WebSocket read error: {e}"));
                    }
                };

                let Message::Text(text) = msg else { continue };
                let Ok(parsed) = serde_json::from_str::<WsMessage>(&text) else { continue };
                if parsed.channel != "trades" { continue; }
                let Some(data) = parsed.data else { continue };
                let Ok(trades) = serde_json::from_value::<Vec<Trade>>(data) else { continue };

                for t in trades {
                    let price: f64 = t.px.parse().unwrap_or(0.0);
                    let size: f64 = t.sz.parse().unwrap_or(0.0);
                    let usd_value = price * size;

                    if usd_value < WHALE_THRESHOLD_USD {
                        continue;
                    }

                    let Some(taker) = t.taker_wallet() else {
                        continue;
                    };

                    let direction = if t.side == "B" { "LONG/BUY" } else { "SHORT/SELL" };
                    println!(
                        "🚨 WHALE PRINT | {} {} | ${:.0} (@ {}) | Taker: {}",
                        t.coin, direction, usd_value, format_price(price), taker
                    );

                    let now = Instant::now();
                    let wallet_info = if usd_value >= ENRICH_THRESHOLD_USD {
                        let cached = recent_lookups
                            .get(taker)
                            .filter(|(last, _)| now.duration_since(*last) < WALLET_CACHE_TTL)
                            .and_then(|(_, info)| info.clone());

                        if cached.is_some() {
                            cached
                        } else {
                            let info = enrich_wallet(http, taker, &t.coin).await;
                            recent_lookups.insert(taker.to_string(), (now, info.clone()));
                            info
                        }
                    } else {
                        None
                    };

                    aggregator::record_trade_sweep(
                        sweeps,
                        taker,
                        &t.coin,
                        &t.side,
                        usd_value,
                        price,
                        now,
                        wallet_info,
                    );
                }
            }
        }
    }
}