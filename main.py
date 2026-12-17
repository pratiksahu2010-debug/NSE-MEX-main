"""NSE F&O Momentum Explosion signal service (signal-only)."""
import asyncio
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, time as dt_time, timezone
from zoneinfo import ZoneInfo
from typing import Any, Dict

import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse

from config import settings
from database.repository import init_database, get_session, save_signal_to_db
from market_data.websocket_client import WebSocketMessage
from strategies.momentum_explosion import MomentumExplosionStrategy

structlog.configure(processors=[structlog.processors.JSONRenderer()])

def _nse_regular_session_expected(now=None) -> bool:
    """Clock-based NSE cash/F&O session window (weekdays; exchange holidays not embedded)."""
    local_now = now or datetime.now(ZoneInfo(settings.timezone))
    local_time = local_now.timetz().replace(tzinfo=None)
    return local_now.weekday() < 5 and dt_time(9, 15) <= local_time < dt_time(15, 30)

logger = structlog.get_logger(__name__)

app_state: Dict[str, Any] = {
    "websocket_client": None,
    "strategy": None,
    "is_running": False,
    "ws_task": None,
    "shutdown_event": None,
    "database_status": "not_initialized",
    "outbox_task": None,
    "last_tick_at": None,
    "last_candle_at": None,
}


async def _database_bootstrap():
    """Initialize Neon and monitor connectivity so transient outages recover."""
    if not settings.database_url:
        app_state["database_status"] = "not_configured"
        logger.error("DATABASE_URL is missing; signals cannot be persisted or delivered")
        return
    delay = 2.0
    initialized = False
    while not app_state["shutdown_event"].is_set():
        session = None
        try:
            if not initialized:
                await init_database()
                initialized = True
            else:
                from sqlalchemy import text
                session = await get_session()
                await session.execute(text("SELECT 1"))
            app_state["database_status"] = "healthy"
            delay = 5.0
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            app_state["database_status"] = "degraded"
            logger.error("Neon database check failed; retrying",error=str(exc),retry_seconds=delay)
            initialized = False
            try:
                await asyncio.wait_for(app_state["shutdown_event"].wait(),timeout=delay)
                return
            except asyncio.TimeoutError:
                delay = min(delay*2.0,30.0)
        finally:
            if session is not None: await session.close()
        try:
            await asyncio.wait_for(app_state["shutdown_event"].wait(),timeout=30.0)
            return
        except asyncio.TimeoutError:
            continue

async def _websocket_bootstrap():
    """Attempt feed startup with bounded exponential retry; never block liveness."""
    delay = max(1.0, float(getattr(settings, "ws_reconnect_base_delay", 2.0)))
    attempt = 0
    while not app_state["shutdown_event"].is_set():
        if app_state.get("database_status") != "healthy":
            try:
                await asyncio.wait_for(app_state["shutdown_event"].wait(),timeout=3.0)
                return
            except asyncio.TimeoutError:
                continue
        attempt += 1
        if app_state["shutdown_event"].is_set():
            return
        try:
            client = await start_websocket()
            if client is None:
                logger.warning("Market data feed remains disabled; configure an authenticated provider")
                return
            logger.info("WebSocket bootstrap succeeded", attempt=attempt)
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("WebSocket bootstrap failed", attempt=attempt, error=str(exc))
            logger.warning("Retrying market data bootstrap with bounded backoff",
                           attempt=attempt, delay_seconds=delay)
            try:
                await asyncio.wait_for(app_state["shutdown_event"].wait(), timeout=delay)
                return
            except asyncio.TimeoutError:
                delay = min(delay * 2, 30.0)


async def _telegram_outbox_dispatcher():
    """Deliver persisted Telegram messages and retry transient failures."""
    from database.repository import get_pending_telegram_outbox, mark_telegram_outbox_sent, mark_telegram_outbox_failed
    from notifications.telegram import send_telegram_signal

    while app_state.get("is_running") and not app_state["shutdown_event"].is_set():
        try:
            if app_state.get("database_status") == "healthy":
                pending = await get_pending_telegram_outbox(limit=10)
                for item in pending:
                    if app_state["shutdown_event"].is_set():
                        return
                    delivered = await send_telegram_signal(item["message"])
                    if delivered:
                        await mark_telegram_outbox_sent(item["id"])
                        logger.info("Telegram outbox delivery succeeded", outbox_id=item["id"],
                                    signal_id=item["signal_id"])
                    else:
                        await mark_telegram_outbox_failed(item["id"], "Telegram send returned false")
                        logger.warning("Telegram outbox delivery failed; retry/dead-letter recorded",
                                       outbox_id=item["id"], attempt=item["attempts"] + 1)
                        await asyncio.sleep(2.0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("Telegram outbox dispatcher error", error=str(exc))
        try:
            await asyncio.wait_for(app_state["shutdown_event"].wait(), timeout=5.0)
            return
        except asyncio.TimeoutError:
            continue


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting NSE F&O Momentum Explosion Signal Bot")
    app_state["shutdown_event"] = asyncio.Event()
    try:
        app_state["strategy"] = MomentumExplosionStrategy()
        app_state["websocket_client"] = None
        app_state["last_tick_at"] = None
        app_state["last_candle_at"] = None
        app_state["database_status"] = "not_initialized"
        app_state["is_running"] = True
        # Liveness is independent of database/feed startup.
        app_state["db_task"] = asyncio.create_task(_database_bootstrap())
        app_state["ws_task"] = asyncio.create_task(_websocket_bootstrap())
        app_state["outbox_task"] = asyncio.create_task(_telegram_outbox_dispatcher())
        logger.info("Application startup complete")
        yield
    except Exception as exc:
        logger.error("Startup/runtime error", error=str(exc))
        raise
    finally:
        await shutdown()


async def shutdown():
    logger.info("Shutting down bot")
    app_state["is_running"] = False
    event = app_state.get("shutdown_event")
    if event:
        event.set()
    for task_key in ("ws_task", "db_task", "outbox_task"):
        task = app_state.get(task_key)
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
    client = app_state.get("websocket_client")
    if client:
        try:
            await client.stop()
        except Exception as exc:
            logger.warning("WebSocket stop failed", error=str(exc))
    app_state["websocket_client"] = None
    try:
        from database.repository import close_database
        await close_database()
    except Exception as exc:
        logger.warning("Database pool disposal failed", error=str(exc))
    logger.info("Bot shutdown complete")


app = FastAPI(
    lifespan=lifespan,
    title="NSE F&O Momentum Explosion Signal Bot",
    description="Closed-candle momentum signal service; SIGNAL_ONLY, no order placement.",
    version="2.0.1",
    docs_url="/docs",
    redoc_url="/redoc",
)


@app.get("/ping", include_in_schema=False)
async def ping():
    """Render liveness probe: no DB access, signal generation, or Telegram calls."""
    return {"status": "ok"}


@app.get("/stats", include_in_schema=False)
async def signal_stats():
    """Signal counts and observed underlying-price outcome statistics."""
    try:
        from database.repository import get_signal_analytics
        return await get_signal_analytics()
    except Exception as exc:
        logger.error("Signal analytics unavailable",error=str(exc))
        return JSONResponse({"error":"analytics_unavailable"},status_code=503)

@app.get("/signals", include_in_schema=False)
async def recent_signals(limit: int = 50, symbol: str = None):
    """Recent persisted signal audit records."""
    try:
        from database.repository import get_signal_history
        return {"signals":await get_signal_history(symbol=symbol,limit=max(1,min(int(limit),200)))}
    except Exception as exc:
        logger.error("Signal history unavailable",error=str(exc))
        return JSONResponse({"error":"signal_history_unavailable"},status_code=503)
@app.get("/ready", include_in_schema=False)
async def readiness_check():
    """Operational readiness: database, authenticated feed, and recent market data."""
    client = app_state.get("websocket_client")
    # Market data is expected only during the regular weekday session window.
    # This is a clock-based check, not an exchange-holiday calendar.
    market_session_expected = _nse_regular_session_expected()
    from market_data.feed_health import evaluate_feed_health
    feed = evaluate_feed_health(client, app_state.get("last_tick_at"), market_session_expected)
    tick_age, pong_age, queue_size = feed["tick_age"], feed["pong_age"], feed["queue_size"]
    market_data_fresh, heartbeat_ok, feed_ok = feed["market_data_fresh"], feed["heartbeat_ok"], feed["feed_ok"]
    db_ok = app_state.get("database_status") == "healthy"
    ready = bool(app_state.get("is_running") and app_state.get("strategy") and db_ok and feed_ok)
    history_complete = bool(client and getattr(client, "history_warmup_complete", False))
    history_metrics = getattr(client, "history_metrics", {}) if client else {}
    seeded_names = sorted({str(item).upper() for item in getattr(client, "history_seeded_symbols", set())}) if client else []
    token_map = getattr(client, "_token_to_symbol", {}) if client else {}
    resolved_names = sorted({str(item).upper() for item in token_map.values()})
    # Fall back only for test doubles/older adapter implementations.
    if client and not resolved_names:
        resolved_names = sorted({str(item).upper() for item in getattr(client, "symbols", [])})
    unseeded_names = sorted(set(resolved_names) - set(seeded_names))
    history_ok = bool(history_complete and seeded_names and not unseeded_names)
    ready = bool(ready and history_ok)
    payload = {"ready":ready,"database":app_state.get("database_status"),
               "websocket":"connected" if client and client.is_connected else "disconnected",
               "market_session_expected":market_session_expected,
               "market_data_fresh":market_data_fresh,
               "websocket_heartbeat_healthy":heartbeat_ok,
               "websocket_healthy":feed_ok,
               "websocket_unhealthy_reasons":feed["unhealthy_reasons"],
               "websocket_health":feed["snapshot"],
               "last_tick_age_seconds":round(tick_age,1) if tick_age is not None else None,
               "last_text_pong_age_seconds":round(pong_age,1) if pong_age is not None else None,
               "last_candle_at":app_state.get("last_candle_at").isoformat() if app_state.get("last_candle_at") else None,
               "queue_size":queue_size,
               "history_warmup_complete":history_complete,
               "history_ready":history_ok,
               "history_seeded_symbols":len(seeded_names),
               "history_cache_seeded_symbols":history_metrics.get("cache_seeded_symbols", 0),
               "history_seeded_symbol_names":seeded_names,
               "history_unseeded_symbol_names":unseeded_names,
               "history_requests_total":history_metrics.get("requests_total", 0),
               "history_rate_limit_count":history_metrics.get("rate_limit_count", 0),
               "history_retry_count":history_metrics.get("retry_count", 0),
               "history_failed_symbols":history_metrics.get("failed_symbols", []),
               "history_pending_symbols":history_metrics.get("pending_symbols", len(unseeded_names)),
               "history_last_success_at":history_metrics.get("last_success_at"),
               "history_request_interval_seconds":history_metrics.get("request_interval_seconds"),
               "history_warmup_elapsed_seconds":history_metrics.get("elapsed_seconds", 0.0),
               "history_warmup_status":history_metrics.get("status", "unknown"),
               "history_next_attempt_at":history_metrics.get("next_attempt_at"),
               "dropped_ticks":getattr(client,"dropped_ticks",0) if client else 0,
               "mode":settings.signal_mode}
    return JSONResponse(payload,status_code=200 if ready else 503)

@app.get("/health", include_in_schema=False)
async def health_check():
    session = None
    db_status = app_state.get("database_status", "unknown")
    try:
        session = await get_session()
        from sqlalchemy import text
        await session.execute(text("SELECT 1"))
        db_status = "healthy"
        app_state["database_status"] = "healthy"
    except Exception as exc:
        db_status = f"error: {str(exc)[:50]}"
        app_state["database_status"] = "degraded"
    finally:
        if session is not None:
            await session.close()

    client = app_state.get("websocket_client")
    return {
        "status": "ok" if db_status == "healthy" and client and client.is_connected else "degraded",
        "database": db_status,
        "websocket": "connected" if client and client.is_connected else "disconnected",
        "websocket_health": client.health_snapshot() if client is not None and callable(getattr(client, "health_snapshot", None)) else None,
        "strategy": "ready" if app_state.get("strategy") else "not_initialized",
        "mode": settings.signal_mode,
        "timezone": settings.timezone,
    }


async def start_websocket():
    """Start authenticated Angel One SmartAPI market data."""
    from config import load_symbol_universe

    provider = str(settings.market_data_provider).lower()
    if "angelone" not in provider and "apiconnect.angelone.in" not in provider:
        logger.error("Unsupported market data provider configured", provider=settings.market_data_provider,
                     supported="Angel One SmartAPI authenticated QUOTE websocket")
        return None

    required = {
        "MARKET_DATA_API_KEY": settings.market_data_api_key,
        "ANGELONE_CLIENT_CODE": settings.angelone_client_code,
        "ANGELONE_PIN": settings.angelone_pin,
        "ANGELONE_TOTP_SECRET": settings.angelone_totp_secret,
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        logger.error("Angel One adapter disabled; missing Render environment variables", missing=missing)
        return None

    session = None
    symbol_list = []
    try:
        session = await get_session()
        from database.repository import SymbolRepository
        active_symbols = await SymbolRepository(session).get_active_symbols()
        symbol_list = [str(item["symbol"]).upper() for item in active_symbols if item.get("is_active")]
    except Exception as exc:
        logger.warning("Could not read symbols from Neon; using configured fallback", error=str(exc))
    finally:
        if session is not None:
            await session.close()

    if not symbol_list:
        symbol_list = [item.symbol.upper() for item in load_symbol_universe()]
    symbol_list = list(dict.fromkeys(symbol_list))
    if not symbol_list:
        raise RuntimeError("No symbols configured for market data subscription")

    # Keep the live feed bounded for Render Free. Neon order is stable (oldest
    # active entries first); the checked-in fallback contains exactly 75 names.
    configured_count = len(symbol_list)
    symbol_limit = int(settings.max_active_symbols)
    if configured_count > symbol_limit:
        logger.warning("Symbol universe capped for current hosting plan",
                       configured_symbols=configured_count, active_limit=symbol_limit,
                       excluded_symbols=symbol_list[symbol_limit:])
        symbol_list = symbol_list[:symbol_limit]
    logger.info("Starting market feed with bounded symbol universe",
                selected_symbols=len(symbol_list), configured_symbols=configured_count,
                symbol_limit=symbol_limit)

    from market_data.angelone_adapter import AngelOneAdapter
    client = AngelOneAdapter(symbols=symbol_list, on_tick_callback=_on_tick)
    app_state["websocket_client"] = client
    try:
        await client.start()
        app_state["is_running"] = True
        return client
    except Exception:
        app_state["websocket_client"] = None
        try:
            await client.stop()
        except Exception:
            pass
        raise


async def _on_tick(message: WebSocketMessage):
    from candles import process_tick_to_candle
    app_state["last_tick_at"] = datetime.now(timezone.utc)
    completed = process_tick_to_candle(
        symbol=message.symbol,
        exchange=message.exchange,
        price=message.price,
        quantity=message.quantity,
        timestamp=message.timestamp,
    )
    if completed is not None:
        app_state["last_candle_at"] = completed.get("timestamp")
        if app_state.get("database_status") == "healthy":
            from database.repository import save_market_candle, update_signal_outcomes
            # The candle cache is additive and restart-safe. Persistence failures
            # are logged by the repository and never alter strategy decisions.
            try:
                await save_market_candle(completed)
            except Exception as cache_exc:
                logger.warning("Completed candle cache write raised unexpectedly; continuing live signal processing",
                               symbol=completed.get("symbol"), error=str(cache_exc))
            await update_signal_outcomes(str(completed.get("symbol") or ""), completed)
        await _evaluate_and_send_signal(completed)


def _has_seeded_history(client, symbol: str) -> bool:
    """Only allow signals after global warm-up and this symbol has a validated REST history seed."""
    if client is None or not getattr(client, "history_warmup_complete", False):
        return False
    seeded = getattr(client, "history_seeded_symbols", set())
    return str(symbol or "").upper() in {str(item).upper() for item in seeded}


async def _evaluate_and_send_signal(candle: dict):
    """Evaluate a completed candle; persist first, then alert (signal-only)."""
    session = None
    try:
        strategy = app_state.get("strategy")
        if strategy is None:
            logger.warning("Strategy not initialized")
            return
        client = app_state.get("websocket_client")
        symbol = str(candle.get("symbol") or "")
        if not _has_seeded_history(client, symbol):
            logger.debug("Signal suppressed until completed historical warm-up is available",
                         symbol=symbol,
                         history_warmup_complete=bool(getattr(client, "history_warmup_complete", False)),
                         symbol_seeded=symbol.upper() in {
                             str(item).upper() for item in getattr(client, "history_seeded_symbols", set())
                         } if client else False)
            return
        # A missing historical seed is a hard safety gate: partial-session VWAP
        # after a restart is not comparable with a full-session VWAP.
        result = strategy.evaluate_candle(candle)
        if result is None:
            return

        from datetime import datetime
        import pytz
        tz = pytz.timezone(settings.timezone)
        candle_ts = candle.get("timestamp")
        if isinstance(candle_ts, str):
            try:
                candle_ts = datetime.fromisoformat(candle_ts.replace("Z", "+00:00"))
            except ValueError:
                candle_ts = None
        if not isinstance(candle_ts, datetime):
            candle_ts = datetime.now(tz)
        if candle_ts.tzinfo is None:
            candle_ts = tz.localize(candle_ts)
        signal_time = candle_ts.astimezone(tz)
        timestamp_utc = signal_time.astimezone(timezone.utc)

        entry = float(candle.get("close") or 0.0)
        atr = float(getattr(result, "atr", 0.0) or 0.0)
        if entry <= 0 or atr <= 0:
            logger.warning("Skipping signal with invalid close/ATR", symbol=candle.get("symbol"))
            return
        direction = str(result.signal_type).upper()
        sl_mult = float(settings.atr_stop_loss_multiplier)
        t1_mult = float(settings.atr_target_multiplier_1)
        t2_mult = float(settings.atr_target_multiplier_2)
        if direction == "CALL":
            stop_loss, target_1, target_2 = entry - atr * sl_mult, entry + atr * t1_mult, entry + atr * t2_mult
        elif direction == "PUT":
            stop_loss, target_1, target_2 = entry + atr * sl_mult, entry - atr * t1_mult, entry - atr * t2_mult
        else:
            logger.warning("Unknown strategy direction", direction=direction)
            return
        risk = abs(entry - stop_loss)
        rr = abs(target_1 - entry) / risk if risk else 0.0

        signal_data = {
            "symbol": str(candle.get("symbol", "UNKNOWN")),
            "exchange": str(candle.get("exchange", "NFO")),
            "signal_type": direction,
            "signal_grade": str(result.grade),
            "underlying_price": entry,
            "entry_zone": candle.get("entry_zone"),
            "stop_loss": stop_loss,
            "target_1": target_1,
            "target_2": target_2,
            "risk_reward_ratio": rr,
            "adx": float(result.adx),
            "plus_di": float(result.plus_di),
            "minus_di": float(result.minus_di),
            "rvol": float(result.rvol),
            "atr": atr,
            "true_range": float(result.true_range),
            "ema9": float(result.ema9),
            "ema21": float(result.ema21),
            "vwap": float(result.vwap),
            "close_position_pct": float(result.close_position),
            "reasons": list(result.reasons or []),
            "timestamp_utc": timestamp_utc,
            "timestamp_kat": signal_time,
            "validity": "Next 5-minute candle",
            "mode": "SIGNAL_ONLY",
        }

        # Best-effort ATM option suggestion from the already-loaded NFO instrument master.
        # Signals and SL/targets remain based exclusively on the NSE underlying price.
        client = app_state.get("websocket_client")
        if client and client.is_connected:
            try:
                option_contract = await asyncio.wait_for(
                    client.select_option_contract(signal_data["symbol"], direction, entry), timeout=15.0)
                if option_contract: signal_data["option_contract"] = option_contract
            except Exception as exc:
                logger.warning("Option contract suggestion unavailable; retaining underlying signal",
                               symbol=signal_data["symbol"], error=str(exc))

        # Compose message before the DB commit; signal and Telegram outbox row
        # are persisted atomically so a process restart cannot lose an alert.
        signal_data["telegram_message"] = _build_telegram_message(result, candle, signal_data)
        try:
            saved_id = await save_signal_to_db(signal_data)
        except Exception:
            # Do not consume the in-memory dedupe slot on a transient DB failure.
            strategy.release_signal(candle, result)
            raise
        if saved_id is None:
            logger.info("Signal not persisted (duplicate or database error); suppressing alert",
                        symbol=signal_data["symbol"], timestamp=timestamp_utc.isoformat())
            return

        logger.info("Signal persisted and queued for Telegram delivery",
                    signal_id=saved_id, symbol=signal_data["symbol"])

        strategy.update_prev_values(
            symbol=signal_data["symbol"],
            adx=signal_data["adx"],
            plus_di=signal_data["plus_di"],
            minus_di=signal_data["minus_di"],
            atr=signal_data["atr"],
            rvol=signal_data["rvol"],
        )
    except Exception as exc:
        logger.error("Signal evaluation/delivery failed", error=str(exc),
                     traceback=__import__("traceback").format_exc())
    finally:
        if session is not None:
            await session.close()


def _build_telegram_message(signal_result: Any, candle: dict, signal_data: dict = None) -> str:
    data = signal_data or {}
    direction = str(signal_result.signal_type).upper()
    is_call = direction == "CALL"
    emoji = "🟩" if is_call else "🟥"
    contract_side = "CE" if is_call else "PE"
    grade = str(signal_result.grade)
    header = "🚀 MOMENTUM EXPLOSION" if grade == "A" else "⚡ EARLY MOMENTUM"
    symbol = str(candle.get("symbol") or data.get("symbol") or "UNKNOWN")
    underlying = float(candle.get("close") or data.get("underlying_price") or 0)
    entry = data.get("underlying_price", underlying)
    sl = data.get("stop_loss")
    t1 = data.get("target_1")
    t2 = data.get("target_2")
    stamp = data.get("timestamp_kat") or candle.get("timestamp") or datetime.now()
    if isinstance(stamp, str):
        try:
            stamp = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        except ValueError:
            stamp = datetime.now()
    time_text = stamp.strftime("%H:%M:%S") if isinstance(stamp, datetime) else str(stamp)

    lines = [
        header,
        f"{emoji} BUY {contract_side} ({direction})",
        f"Underlying Symbol: {symbol}",
        f"Grade: {grade}",
        f"Underlying: ₹{underlying:.2f}",
        f"Underlying Entry: ₹{float(entry):.2f}",
        "IMPORTANT: SL/targets below are UNDERLYING price levels, not option-premium levels.",
    ]
    if sl is not None:
        lines.append(f"Underlying Stop Loss: ₹{float(sl):.2f}")
    if t1 is not None:
        lines.append(f"Underlying Target 1: ₹{float(t1):.2f}")
    if t2 is not None:
        lines.append(f"Underlying Target 2: ₹{float(t2):.2f}")
    if data.get("risk_reward_ratio") is not None:
        lines.append(f"Risk/Reward (T1): 1:{float(data['risk_reward_ratio']):.2f}")
    option = data.get("option_contract")
    if option:
        lines.extend([
            f"Suggested Option: {option.get('trading_symbol')}",
            f"Expiry / Strike: {option.get('expiry')} / {float(option.get('strike')):.2f} {option.get('option_type')}",
            f"Lot Size: {option.get('lot_size') or 'n/a'}",
            "Contract selected from instrument master; live option liquidity is not verified.",
        ])
        if option.get("premium_ltp") is not None:
            lines.append(f"Option LTP Snapshot: ₹{float(option['premium_ltp']):.2f} (snapshot only)")
    else:
        lines.append("Suggested Option: unavailable; this alert is based on the underlying only.")

    lines.extend([
        f"ADX: {float(signal_result.adx):.1f}",
        f"+DI: {float(signal_result.plus_di):.1f}",
        f"-DI: {float(signal_result.minus_di):.1f}",
        f"RVOL: {float(signal_result.rvol):.2f}",
        f"ATR: {float(signal_result.atr):.2f}",
        f"EMA9: {float(signal_result.ema9):.2f}",
        f"EMA21: {float(signal_result.ema21):.2f}",
        f"VWAP: {float(signal_result.vwap):.2f}",
        f"Signal Time (IST): {time_text}",
        "Validity: Next 5-minute candle",
        "Mode: SIGNAL ONLY — NO ORDERS",
        "Reasons:",
    ])
    lines.extend(f"• {reason}" for reason in (signal_result.reasons or []))
    return "\n".join(lines)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8080")),
                log_level=str(getattr(settings, "log_level", "INFO")).lower())
