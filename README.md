# ⚡ hl-radar

**Real-time order-flow intelligence for Hyperliquid, written in Rust.**

hl-radar listens to every trade on Hyperliquid mainnet, spots large takers, groups their fills into *sweeps*, looks up who is behind them, and tells you what they are actually doing: opening a position, adding to it, covering a short or flipping sides.

```
🚨 WHALE PRINT | BTC LONG/BUY | $212,400 (@ 97,412) | Taker: 0x7a3…91c
  ↳ Taker 0x7a3…91c | Equity: $1,840,000 | Notional: $5,520,000 (3.0x eff) | BTC: 12.4 BTC (cross 10x)
✅ FLUSHED SWEEP | 🟢 $640K BTC LONG ENTRY / ADD | Size: $640K (7 fills: 97,380 → 97,455) | Taker: 0x7a3…91c
```
<sub>Illustrative output; the format matches the engine's logs.</sub>

---

## How it works

```mermaid
flowchart LR
    HL["Hyperliquid WS<br/>trades: BTC · ETH · SOL · HYPE"] --> F{"fill ≥ $50k?"}
    F -- yes --> E["Wallet enrichment<br/>clearinghouseState API<br/>30 s cache"]
    E --> S["Sweep buffer<br/>per wallet · coin · side"]
    S -- "2 s idle and total ≥ $150k" --> C["Intent classifier"]
    C --> WS["Local WebSocket<br/>ws://127.0.0.1:8080"]
    C --> TG["Telegram alert"]
```

1. **Ingest.** Subscribes to the `trades` stream for BTC, ETH, SOL and HYPE, with a keep-alive ping every 20 s and automatic reconnect if the stream drops.
2. **Filter.** Any fill worth $50k or more is a *whale print*.
3. **Enrich.** Fetches the taker's account (equity, total notional, effective leverage, current position in that coin). Results are cached for 30 s, so a wallet that is sweeping doesn't trigger a flood of API calls.
4. **Aggregate.** Fills are grouped by `(wallet, coin, side)`. A sweep closes after 2 s with no new fills and is only reported if it totals **$150k or more**.
5. **Classify.** The trade side is combined with the wallet's current position in that coin:

| Side | Position | Intent |
|---|---|---|
| Buy | long | 🟢 Long entry / add |
| Buy | short | 🩳 Short cover |
| Buy | flat | ✅ Short closed / flipped |
| Sell | short | 🔴 Short entry / add |
| Sell | long | 💰 Long exit / trim |
| Sell | flat | ⚠️ Long closed / flipped |

6. **Broadcast.** Each sweep goes out as JSON on a local WebSocket (for a dashboard) and, optionally, as a Telegram message.

## Run it

```bash
git clone https://github.com/ryn-is-not-available/hl-radar.git
cd hl-radar
cargo run --release
```

Telegram alerts are optional. To turn them on, create a `.env` file:

```env
TELEGRAM_BOT_TOKEN=your_bot_token
TELEGRAM_CHAT_ID=your_chat_id
```

Without it, sweeps are printed to stdout only.

### Consume the stream

Connect any WebSocket client to `ws://127.0.0.1:8080`. Each message is one sweep:

```json
{
  "coin": "BTC",
  "side": "B",
  "intent_emoji": "🟢",
  "intent_label": "LONG ENTRY / ADD",
  "total_usd": 640000.0,
  "fill_count": 7,
  "start_px": 97380.0,
  "end_px": 97455.0,
  "taker_short": "0x7a3…91c",
  "acct_val": 1840000.0,
  "effective_lev": 3.0,
  "coin_pos": "12.4 BTC (cross 10x)"
}
```
<sub>Abridged. The full event also includes `id`, `timestamp_ms`, `taker_wallet` and `total_notional`.</sub>

## Stack

`Rust` · `Tokio` (async runtime, `select!`, broadcast channels) · `tokio-tungstenite` · `reqwest` · `serde`

## Tuning

Thresholds are constants in `src/hyperliquid.rs` and `src/aggregator.rs`:

| Constant | Default |
|---|---|
| `COINS` | BTC, ETH, SOL, HYPE |
| `WHALE_THRESHOLD_USD` | $50,000 |
| `SWEEP_FLUSH_THRESHOLD_USD` | $150,000 |
| `SWEEP_IDLE_TIMEOUT` | 2 s |
| `WALLET_CACHE_TTL` | 30 s |

---

<sub>Not financial advice. Read-only: the engine never places orders.</sub>
