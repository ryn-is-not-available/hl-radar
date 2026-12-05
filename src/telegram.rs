use reqwest::Client;
use serde_json::json;

pub struct TelegramConfig {
    pub bot_token: String,
    pub chat_id: String,
}

impl TelegramConfig {
    pub fn from_env() -> Option<Self> {
        let bot_token = std::env::var("TELEGRAM_BOT_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty())?;
        let chat_id = std::env::var("TELEGRAM_CHAT_ID")
            .ok()
            .filter(|s| !s.trim().is_empty())?;
        Some(Self { bot_token, chat_id })
    }
}

pub async fn send_alert(http: &Client, tg: &TelegramConfig, text: &str) {
    let endpoint = format!("https://api.telegram.org/bot{}/sendMessage", tg.bot_token);
    let payload = json!({
        "chat_id": tg.chat_id,
        "text": text,
        "disable_web_page_preview": true
    });

    match http.post(&endpoint).json(&payload).send().await {
        Ok(resp) => {
            if let Err(err) = resp.error_for_status() {
                eprintln!("   ↳ Telegram API rejected message: {err}");
            }
        }
        Err(err) => eprintln!("   ↳ Telegram network error: {err}"),
    }
}