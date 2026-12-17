# NSE-MEX — Repair & Audit Summary

This document reflects the current source after direct commits to the default `main` branch. It supersedes the original initial-delivery checklist, which claimed validations that had not actually been performed.

## Code changes

- Fixed dependency pins and reduced unnecessary runtime packages.
- Added official Angel One SmartAPI WebSocket V2 adapter using QUOTE mode, session login with TOTP, token resolution, batch subscription, TLS certificate verification, reconnect/backoff, and token refresh.
- Removed the old hard-coded unauthenticated NSE WebSocket endpoint and its parallel strategy/Telegram code path.
- Rebuilt the 5-minute candle builder so the boundary tick closes the prior candle before it initializes the next candle. It emits every completed candle to the strategy.
- Added rolling EMA9/EMA21, Wilder ADX14/+DI/-DI, Wilder ATR14, daily intraday VWAP, and rolling RVOL based only on prior completed bars.
- Replaced the placeholder strategy with directional EMA/VWAP/DI confirmation and practical Grade A/B expansion gates.
- Fixed configuration aliasing, provider URL validation, symbol universe fallback, and signal-only/order-disabled enforcement.
- Made Render liveness independent of database/feed startup; added `/ping` and degraded `/health` reporting.
- Added UTC-aware database timestamps and corrected nested SQLAlchemy transaction usage.
- Added a Telegram outbox that atomically persists the alert with the signal, retries delivery, and dead-letters after five failed attempts.
- Added unit tests for candle boundaries, Grade A CALL, Grade B PUT, and missing indicator warm-up, plus GitHub Actions CI.
- Updated README and STARTUP_GUIDE to match the current setup and operational limits.

## Remaining external setup / validation

- Angel One feed authentication requires the Render secrets `ANGELONE_CLIENT_CODE`, `ANGELONE_PIN`, and `ANGELONE_TOTP_SECRET` plus `MARKET_DATA_API_KEY`. The current service environment previously contained only the API key/secret pair; feed availability must be checked after those required credentials are added.
- Existing Neon database migrations/schema compatibility need to be validated against the actual user database. `create_all` creates new tables but does not alter pre-existing table definitions.
- GitHub Actions tests are newly configured; the latest run must finish and pass before the code is treated as validated.
- Render build/live status must be checked for the latest commit; a prior commit was live, but later source updates were queued/in progress at the time of this report.
- Live market-data, Telegram delivery, and market-hours signal acceptance tests require valid user credentials and an active market session.
- RVOL is a rolling recent-bar baseline, not a historical same-time-of-day multi-session dataset.
- Signals are on underlying prices; option strike/expiry/premium/lot-cost selection is not implemented.

## Safety

The service remains signal-only. It rejects `SIGNAL_MODE` values other than `SIGNAL_ONLY` and rejects `ORDERS_ENABLED=true`. It has no order-placement flow.
