use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
pub struct WsMessage {
    pub channel: String,
    pub data: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
pub struct Trade {
    pub coin: String,
    pub side: String, // "B" (Buy) or "A" (Ask/Sell)
    pub px: String,
    pub sz: String,
    pub users: Option<[String; 2]>, // [buyer_wallet, seller_wallet]
}

impl Trade {
    pub fn taker_wallet(&self) -> Option<&str> {
        let [buyer, seller] = self.users.as_ref()?;
        match self.side.as_str() {
            "B" => Some(buyer.as_str()),
            "A" => Some(seller.as_str()),
            _ => None,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ClearinghouseRequest<'a> {
    #[serde(rename = "type")]
    pub req_type: &'a str,
    pub user: &'a str,
}

#[derive(Debug, Deserialize)]
pub struct ClearinghouseState {
    #[serde(rename = "marginSummary")]
    pub margin_summary: MarginSummary,
    #[serde(rename = "assetPositions", default)]
    pub asset_positions: Vec<AssetPositionWrapper>,
}

#[derive(Debug, Deserialize)]
pub struct MarginSummary {
    #[serde(rename = "accountValue")]
    pub account_value: String,
    #[serde(rename = "totalNtlPos")]
    pub total_ntl_pos: String,
}

#[derive(Debug, Deserialize)]
pub struct AssetPositionWrapper {
    pub position: PositionData,
}

#[derive(Debug, Deserialize)]
pub struct PositionData {
    pub coin: String,
    pub szi: String,
    pub leverage: LeverageData,
}

#[derive(Debug, Deserialize)]
pub struct LeverageData {
    #[serde(rename = "type")]
    pub lev_type: String,
    pub value: f64,
}

#[derive(Debug, Clone)]
pub struct EnrichedWalletInfo {
    pub acct_val: f64,
    pub total_notional: f64,
    pub effective_lev: f64,
    pub coin_pos: String,
}

/// Structured event streamed over ws://127.0.0.1:8080 to the Next.js execution terminal
#[derive(Debug, Clone, Serialize)]
pub struct RadarSweepEvent {
    pub id: String,
    pub timestamp_ms: u64,
    pub coin: String,
    pub side: String,         // "B" or "A"
    pub intent_emoji: String, // "🟢", "🔴", "🩳", "💰", etc.
    pub intent_label: String, // "LONG ENTRY / ADD", "SHORT COVER", etc.
    pub total_usd: f64,
    pub fill_count: usize,
    pub start_px: f64,
    pub end_px: f64,
    pub taker_wallet: String,
    pub taker_short: String,
    pub acct_val: Option<f64>,
    pub total_notional: Option<f64>,
    pub effective_lev: Option<f64>,
    pub coin_pos: Option<String>,
}

pub fn format_compact_usd(amount: f64) -> String {
    let abs = amount.abs();
    if abs >= 1_000_000.0 {
        format!("${:.2}M", amount / 1_000_000.0)
    } else if abs >= 1_000.0 {
        format!("${:.1}K", amount / 1_000.0)
    } else {
        format!("${:.0}", amount)
    }
}

pub fn format_price(px: f64) -> String {
    if px >= 100.0 {
        format!("${:.0}", px)
    } else if px >= 1.0 {
        format!("${:.2}", px)
    } else {
        format!("${:.4}", px)
    }
}

pub fn short_wallet(wallet: &str) -> String {
    if wallet.len() > 10 {
        format!("{}...{}", &wallet[..6], &wallet[wallet.len() - 4..])
    } else {
        wallet.to_string()
    }
}