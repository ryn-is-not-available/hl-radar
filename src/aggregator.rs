use crate::models::{
    format_compact_usd, format_price, short_wallet, EnrichedWalletInfo, RadarSweepEvent,
};
use crate::telegram::{self, TelegramConfig};
use reqwest::Client;
use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;

pub const SWEEP_FLUSH_THRESHOLD_USD: f64 = 150_000.0;
pub const SWEEP_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub struct SweepBuffer {
    pub total_usd: f64,
    pub fill_count: usize,
    pub start_px: f64,
    pub end_px: f64,
    pub last_fill_at: Instant,
    pub wallet_info: Option<EnrichedWalletInfo>,
}

impl SweepBuffer {
    pub fn new(
        usd_value: f64,
        price: f64,
        now: Instant,
        wallet_info: Option<EnrichedWalletInfo>,
    ) -> Self {
        Self {
            total_usd: usd_value,
            fill_count: 1,
            start_px: price,
            end_px: price,
            last_fill_at: now,
            wallet_info,
        }
    }

    pub fn record_fill(
        &mut self,
        usd_value: f64,
        price: f64,
        now: Instant,
        wallet_info: Option<EnrichedWalletInfo>,
    ) {
        self.total_usd += usd_value;
        self.fill_count += 1;
        self.end_px = price;
        self.last_fill_at = now;
        if wallet_info.is_some() {
            self.wallet_info = wallet_info;
        }
    }
}

pub type SweepMap = HashMap<(String, String, String), SweepBuffer>;

fn parse_signed_pos(coin_pos: &str) -> Option<f64> {
    if coin_pos.eq_ignore_ascii_case("flat/closed") {
        return Some(0.0);
    }
    coin_pos
        .split_whitespace()
        .next()
        .and_then(|num| num.parse::<f64>().ok())
}

fn classify_sweep_intent(
    side: &str,
    wallet_info: Option<&EnrichedWalletInfo>,
) -> (&'static str, &'static str) {
    let is_buy = side == "B";
    let szi = wallet_info.and_then(|info| parse_signed_pos(&info.coin_pos));

    match (is_buy, szi) {
        (true, Some(sz)) if sz > 0.0 => ("🟢", "LONG ENTRY / ADD"),
        (true, Some(sz)) if sz < 0.0 => ("🩳", "SHORT COVER"),
        (true, Some(_)) => ("✅", "SHORT CLOSED / FLIPPED"),
        (true, None) => ("🟢", "BUY SWEEP"),

        (false, Some(sz)) if sz < 0.0 => ("🔴", "SHORT ENTRY / ADD"),
        (false, Some(sz)) if sz > 0.0 => ("💰", "LONG EXIT / TRIM"),
        (false, Some(_)) => ("⚠️", "LONG CLOSED / FLIPPED"),
        (false, None) => ("🔴", "SELL SWEEP"),
    }
}

pub fn record_trade_sweep(
    sweeps: &mut SweepMap,
    taker: &str,
    coin: &str,
    side: &str,
    usd_value: f64,
    price: f64,
    now: Instant,
    wallet_info: Option<EnrichedWalletInfo>,
) {
    let key = (taker.to_string(), coin.to_string(), side.to_string());
    sweeps
        .entry(key)
        .and_modify(|buf| buf.record_fill(usd_value, price, now, wallet_info.clone()))
        .or_insert_with(|| SweepBuffer::new(usd_value, price, now, wallet_info));
}

pub async fn flush_expired(
    http: &Client,
    tg: Option<&TelegramConfig>,
    tx: &broadcast::Sender<RadarSweepEvent>,
    sweeps: &mut SweepMap,
    now: Instant,
) {
    let expired_keys: Vec<(String, String, String)> = sweeps
        .iter()
        .filter(|(_, buf)| now.duration_since(buf.last_fill_at) >= SWEEP_IDLE_TIMEOUT)
        .map(|(k, _)| k.clone())
        .collect();

    for key in expired_keys {
        let Some(buf) = sweeps.remove(&key) else {
            continue;
        };

        if buf.total_usd < SWEEP_FLUSH_THRESHOLD_USD {
            continue;
        }

        let (wallet, coin, side) = &key;
        let (emoji, intent_label) = classify_sweep_intent(side, buf.wallet_info.as_ref());
        let wallet_short = short_wallet(wallet);

        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let event = RadarSweepEvent {
            id: format!("{}-{}-{}", timestamp_ms, coin, &wallet_short),
            timestamp_ms,
            coin: coin.clone(),
            side: side.clone(),
            intent_emoji: emoji.to_string(),
            intent_label: intent_label.to_string(),
            total_usd: buf.total_usd,
            fill_count: buf.fill_count,
            start_px: buf.start_px,
            end_px: buf.end_px,
            taker_wallet: wallet.clone(),
            taker_short: wallet_short.clone(),
            acct_val: buf.wallet_info.as_ref().map(|i| i.acct_val),
            total_notional: buf.wallet_info.as_ref().map(|i| i.total_notional),
            effective_lev: buf.wallet_info.as_ref().map(|i| i.effective_lev),
            coin_pos: buf.wallet_info.as_ref().map(|i| i.coin_pos.clone()),
        };

        // Broadcast to any connected Next.js terminal clients (ignore error if 0 UI clients connected)
        let _ = tx.send(event);

        let fill_word = if buf.fill_count == 1 { "fill" } else { "fills" };
        let header = format!(
            "{emoji} {} {coin} {intent_label}\nSize: {} ({} {fill_word}: {} → {}) | Taker: {}",
            format_compact_usd(buf.total_usd),
            format_compact_usd(buf.total_usd),
            buf.fill_count,
            format_price(buf.start_px),
            format_price(buf.end_px),
            wallet_short,
        );

        let full_msg = if let Some(info) = &buf.wallet_info {
            if info.acct_val > 0.0 {
                format!(
                    "{header}\nEquity: {} | Notional: {} ({:.1}x) | Pos: {}",
                    format_compact_usd(info.acct_val),
                    format_compact_usd(info.total_notional),
                    info.effective_lev,
                    info.coin_pos
                )
            } else {
                format!(
                    "{header}\nAccount: Sub-Account / Unified Margin | Pos: {}",
                    info.coin_pos
                )
            }
        } else {
            header
        };

        println!("✅ FLUSHED SWEEP | {}", full_msg.replace('\n', " | "));

        if let Some(tg_cfg) = tg {
            telegram::send_alert(http, tg_cfg, &full_msg).await;
        }
    }
}