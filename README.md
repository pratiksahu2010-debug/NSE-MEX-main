# NSE-MEX — NSE F&O Momentum Signal Bot

NSE-MEX is a **signal-only** 5-minute momentum-explosion service. It uses closed candles, calculates EMA 9/21, intraday VWAP, ADX14/+DI/-DI, ATR14, and relative volume, stores qualifying signals in Neon PostgreSQL, and delivers Telegram alerts through a durable outbox.

> **Safety:** This repository does not place orders. The service rejects any configuration other than `SIGNAL_MODE=SIGNAL_ONLY` and `ORDERS_ENABLED=false`. Signals are generated from underlying prices. The bot can attach a nearest-expiry ATM option suggestion and optional LTP snapshot, but SL/targets remain underlying levels—not option-premium risk levels.

## Signal filters

- **Grade A / Momentum Explosion:** EMA9/21 trend aligned; close and VWAP agree; DI confirms direction; ADX ≥25 and rising; RVOL ≥2.0; TR ≥1.5×ATR14; close in the outer 20% of the candle.
- **Grade B / Early Momentum:** same directional confirmation; ADX ≥22 and rising; RVOL ≥1.5; TR ≥1.2×ATR14; close in the outer 25%.
- Calls require bullish EMA/VWAP/+DI confirmation. Puts require bearish EMA/VWAP/-DI confirmation.
- Indicators are computed only from completed bars. EMA and ADX warm-up is required before signals can qualify.
- RVOL compares the current completed-bar volume against a rolling baseline of prior completed bars only (no current-candle leakage).
- A configurable symbol-level cooldown (default four completed candles) suppresses repeated alerts after a signal.

## Market data

The current live adapter is **Angel One SmartAPI WebSocket V2** in QUOTE mode. It:
- authenticates using SmartAPI session login and TOTP,
- resolves configured underlying symbols from one cached Angel One instrument-master snapshot; ambiguous/missing matches are skipped,
- subscribes in bounded batches,
- verifies TLS certificates,
- reconnects with exponential backoff and refreshes session tokens.
- converts `volume_trade_for_the_day` into non-negative per-session volume deltas; it does not mistake repeated `last_traded_quantity` quote fields for new traded volume.
- rejects out-of-order ticks before OHLCV/VWAP mutation.
- processes callbacks through a bounded 5,000-message asyncio queue and reports dropped ticks.
- best-effort seeds up to seven calendar days of completed 5-minute candles after the live socket connects; live ticks are not blocked by warm-up.
- signal generation is held until warm-up finishes and that underlying has a historical seed, avoiding alerts with a partial-session VWAP after a restart.

The adapter requires these Render environment variables:
- `MARKET_DATA_API_KEY`
- `ANGELONE_CLIENT_CODE`
- `ANGELONE_PIN`
- `ANGELONE_TOTP_SECRET`

If any are missing, the web service still starts and `/ping` remains available, but the market-data feed stays disabled and `/health` reports degraded. The user must provide valid, licensed Angel One market-data access. Never commit credentials to GitHub.

Configured symbols are underlying NSE cash symbols. The live subscription is hard-capped by `MAX_ACTIVE_SYMBOLS` (default **75**, set to 75 in `render.yaml`) to keep the Render Free workload bounded. Active Neon symbols are read in stable insertion order and only the first 75 are subscribed; if the Neon symbol table is empty or inaccessible, the bot uses the checked-in 75-symbol fallback universe from `config.py`. Angel One exact instrument resolution may skip unavailable or ambiguous symbols, so the number successfully subscribed can be lower than 75. The cap is a maximum, not a promise that all 75 instruments resolve or receive uninterrupted ticks.

## Render + Neon + Telegram

1. Create a Neon PostgreSQL database and set `DATABASE_URL` to its psycopg-compatible connection string (SSL required).
2. Set `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` on Render.
3. Add the Angel One environment variables listed above in Render’s Environment page.
4. Deploy the main branch using the checked-in `render.yaml`.
5. Render start command: `uvicorn main:app --host 0.0.0.0 --port $PORT`.
6. `GET /ping` is a silent liveness endpoint; `GET /health` reports database/feed/strategy status; `GET /ready` reports operational readiness and feed freshness.
7. `GET /signals?limit=50&symbol=RELIANCE` returns recent signal records; `GET /stats` returns signal counts, win rate, net R, average R, profit factor, and average MFE/MAE. These are gross underlying-price metrics; costs and slippage are not included.

The database saves each signal, its pending outcome record, and its Telegram outbox message in the same transaction. A background dispatcher retries delivery and moves alerts to a dead-letter state after five failed attempts. Outcomes are measured on the underlying: entry uses the next completed candle open, SL wins same-candle ambiguity, and TP1/TP2 outcomes are observational only. Database connection pools are constrained for Render Free.

## Local setup

```bash
python -m venv .venv
# Activate the virtual environment for your OS
pip install -r requirements.txt
cp .env.example .env
python main.py
```

Run unit tests:

```bash
pip install -r requirements-dev.txt
pytest -q
```

GitHub Actions runs these tests on pushes and pull requests to `main`.

## Known operational constraints

- Live market data requires valid Angel One credentials and instrument access.
- The default Render Free configuration caps the universe at 75 underlying symbols; monitor dropped ticks, queue depth, memory, and feed freshness before changing the cap. Render Free web services can spin down when idle and are not a reliable always-on host for a continuous market-data WebSocket.
- Historical warm-up is best-effort and subject to Angel One historical API availability/rate limits. If it fails for a symbol, signals for that symbol remain suppressed rather than using an incomplete intraday VWAP.
- Rolling indicator history is in-memory and is re-seeded after a process restart; it is not persisted in Neon.
- RVOL uses recent prior bars rather than a multi-day, time-of-day historical volume archive.
- Cash-index feeds may not provide usable traded volume. When completed-bar volume or its RVOL baseline is unavailable, the strategy deliberately emits no index signal; it does not fabricate volume or silently substitute futures volume.
- Option suggestions use the instrument master to identify the nearest-expiry ATM CE/PE. Liquidity is not confirmed by this selector; a premium is attached only when a fresh quote is already available from the selected-contract WebSocket subscription. Angel One does not provide a general option-chain endpoint here, so this is not a full streaming option-chain feed.
- Option premium SL/targets are intentionally not fabricated. The displayed SL/targets and outcome tracking are based on the underlying instrument, not the option premium.
- Use historical/out-of-sample validation and account for slippage before relying on alerts.

This project is for educational/research purposes. F&O trading involves substantial risk; no performance guarantee is made.
