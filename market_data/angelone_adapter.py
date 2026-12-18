"""Angel One SmartAPI QUOTE-mode WebSocket adapter.

Uses the official SmartAPI SDK in a dedicated worker thread, with TLS
certificate verification enforced and callback handoff to the asyncio loop.
Only market data is subscribed; this module never places orders.
"""
import asyncio
import json
import logging
import math
import os
import random
import ssl
import threading
import time
import traceback
from collections import OrderedDict
from datetime import datetime
from typing import Callable, Optional
from zoneinfo import ZoneInfo

import structlog
import websocket
import requests

from options.contract_selector import SCRIP_MASTER_URL

from config import settings
from market_data.websocket_client import WebSocketMessage

logger = structlog.get_logger(__name__)
IST = ZoneInfo(settings.timezone)


class AngelOneAdapter:
    def __init__(self, symbols: list[str], on_tick_callback: Callable):
        self.symbols = list(dict.fromkeys(str(s).strip().upper() for s in symbols if s))
        self.on_tick_callback = on_tick_callback
        self.is_connected = False
        self._loop = None
        self._client = None
        self._runner_task = None
        self._connected_event = None
        self._async_stop_event = None
        self._stop_event = threading.Event()
        self._token_to_symbol = {}
        self._instrument_master = None
        self._daily_volume_by_token = {}
        self._option_selector = None
        self._option_lock = None
        self._option_token_to_contract = {}
        self._option_quotes = {}
        self._option_token_last_used = OrderedDict()
        self._subscribed_option_tokens = set()
        self._option_subscription_limit = 200
        self._api = None
        self._refresh_token = None
        self._auth_token = None
        self._feed_token = None
        self._wsapp = None
        self._tick_queue = None
        self._tick_queue_capacity = 5000
        # Reserve capacity before scheduling onto the asyncio loop. This bounds
        # both callbacks waiting in the loop's ready queue and messages in the
        # asyncio queue, not just the latter.
        self._tick_slots = threading.BoundedSemaphore(self._tick_queue_capacity)
        self._tick_metrics_lock = threading.Lock()
        self._pending_tick_handoffs = 0
        self._tick_overflowed = False
        self._tick_worker_task = None
        self._history_task = None
        self._option_master_task = None
        self.last_tick_received_at = None
        self.last_text_pong_at = None
        # --- WebSocket health / reconnect state (exposed via health_snapshot()) ---
        self.connection_status = "disconnected"
        self.last_ping_sent_at = None
        self.last_connected_at = None
        self.reconnect_count = 0
        self.session_refresh_count = 0
        self.last_session_refresh_at = None
        self.last_disconnect_reason = None
        self.last_disconnect_at = None
        self.last_close_code = None
        self.last_close_message = None
        self.last_error = None
        self.subscription_confirmed = False
        self.subscription_confirmed_via = None
        self.subscription_error = None
        self.expected_symbol_count = 0
        self.subscribed_symbol_count = 0
        # Per-connection bookkeeping (reset by _reset_connection_state()).
        self._client_close_reason = None
        self._disconnect_logged = False
        self._open_mono = None
        self._subscribed_mono = None
        self._ping_mono = None
        self._pong_mono = None
        self._unanswered_since = None  # monotonic time of the oldest ping without a pong
        # Angel One Streaming 2.0 requires a text "ping" every 30 seconds.
        self._connect_lock = threading.Lock()  # at most one live socket
        self._heartbeat_interval = 30.0
        self._pong_timeout = 20.0              # unanswered ping => stale => reconnect
        self._monitor_tick = 1.0
        self._connect_timeout = 20.0
        self._subscription_confirm_timeout = 30.0
        self._session_refresh_timeout = 45.0
        self._max_refresh_failures = 3
        self._max_backoff = 60.0
        self._rng = random.Random()
        self.dropped_ticks = 0
        self.history_seeded_symbols = set()
        self.history_warmup_complete = False
        self.history_metrics = {
            "requests_total": 0,
            "rate_limit_count": 0,
            "retry_count": 0,
            "failed_symbols": [],
            "pending_symbols": len(self.symbols),
            "last_success_at": None,
            "request_interval_seconds": max(30.0, float(os.getenv("ANGELONE_HISTORY_REQUEST_INTERVAL_SECONDS", "30"))),
            "elapsed_seconds": 0.0,
            "status": "not_started",
            "next_attempt_at": None,
            "cache_seeded_symbols": 0,
        }

    def _validate_credentials(self):
        required = {
            "MARKET_DATA_API_KEY": settings.market_data_api_key,
            "ANGELONE_CLIENT_CODE": getattr(settings, "angelone_client_code", None),
            "ANGELONE_PIN": getattr(settings, "angelone_pin", None),
            "ANGELONE_TOTP_SECRET": getattr(settings, "angelone_totp_secret", None),
        }
        missing = [key for key, value in required.items() if not value]
        if missing:
            raise RuntimeError("Angel One WebSocket credentials missing: " + ", ".join(missing))

    @staticmethod
    def _normalise_instrument_name(value):
        return "".join(ch for ch in str(value or "").upper() if ch.isalnum())

    def _download_instrument_master(self):
        """Download Angel One's master once; never issue one searchScrip call per symbol."""
        response = requests.get(SCRIP_MASTER_URL, timeout=20)
        response.raise_for_status()
        rows = response.json()
        if not isinstance(rows, list) or not rows:
            raise RuntimeError("Angel One instrument master was empty or invalid")
        return rows

    def _resolve_underlying_tokens(self, rows):
        """Resolve only F&O-eligible NSE underlyings, never AF/BE/BL/IQ series."""
        from options.contract_selector import INDEX_ALIASES, canonical_underlying
        index_aliases = INDEX_ALIASES
        nfo_eligible = set()
        for row in rows:
            if str(row.get("exch_seg", "")).upper() != "NFO":
                continue
            kind = str(row.get("instrumenttype", "")).upper()
            if kind not in {"OPTIDX", "OPTSTK"}:
                continue
            name = self._normalise_instrument_name(row.get("name"))
            if name:
                nfo_eligible.add(name)

        nse_rows = [row for row in rows if str(row.get("exch_seg", "")).upper() == "NSE"]
        resolved = {}
        for configured in self.symbols:
            symbol = configured.strip().upper()
            if symbol.endswith("-EQ"):
                symbol = symbol[:-3]
            elif symbol.endswith(("-AF", "-BE", "-BL", "-IQ")):
                logger.warning("Rejecting non-EQ NSE series in configured underlying list", symbol=symbol)
                continue
            symbol = canonical_underlying(symbol)
            normalised = self._normalise_instrument_name(symbol)
            aliases = index_aliases.get(symbol)
            chosen = None
            if aliases:
                normalized_aliases = {self._normalise_instrument_name(alias) for alias in aliases}
                if not normalized_aliases.intersection(nfo_eligible):
                    logger.warning("Configured index has no matching NFO derivative contracts in instrument master",
                                   symbol=symbol)
                    continue
                candidates = []
                for row in nse_rows:
                    kind = str(row.get("instrumenttype", "")).upper()
                    if kind != "AMXIDX":
                        continue
                    row_names = {
                        self._normalise_instrument_name(row.get("symbol")),
                        self._normalise_instrument_name(row.get("name")),
                    }
                    if normalized_aliases.intersection(row_names):
                        candidates.append(row)
            else:
                if self._normalise_instrument_name(symbol) not in nfo_eligible:
                    logger.warning("Configured symbol is not present in Angel One NFO instrument master",
                                   symbol=symbol)
                    continue
                # Only the exact NSE EQ series is a valid cash underlying.
                candidates = [
                    row for row in nse_rows
                    if str(row.get("tradingsymbol", row.get("symbol", ""))).strip().upper() == symbol + "-EQ"
                    and str(row.get("instrumenttype", "EQ")).upper() in {"EQ", ""}
                ]
            if len(candidates) != 1:
                logger.error("Angel One underlying mapping missing or ambiguous; skipping",
                             symbol=symbol, exact_matches=len(candidates))
                continue
            chosen = candidates[0]
            token = str(chosen.get("token", chosen.get("symboltoken", ""))).strip()
            tradingsymbol = str(chosen.get("tradingsymbol", chosen.get("symbol", ""))).strip().upper()
            if not token or token in resolved:
                logger.error("Angel One token missing or duplicated; skipping underlying",
                             symbol=symbol, token=token)
                continue
            resolved[token] = symbol
            logger.info("Resolved F&O underlying from instrument master", symbol=symbol,
                        token=token, tradingsymbol=tradingsymbol,
                        segment="NSE_INDEX" if aliases else "NSE_EQ")
        if not resolved:
            raise RuntimeError("Angel One instrument master could not resolve any configured F&O underlyings")
        return resolved

    def _login_and_resolve(self):
        """Login once and resolve all underlyings locally from one instrument-master download."""
        self._validate_credentials()
        from SmartApi import SmartConnect
        import pyotp

        api = SmartConnect(api_key=settings.market_data_api_key)
        totp = pyotp.TOTP(settings.angelone_totp_secret).now()
        login = api.generateSession(settings.angelone_client_code, settings.angelone_pin, totp)
        if not login or not login.get("status") or not login.get("data"):
            raise RuntimeError("Angel One SmartAPI login failed; verify client code, PIN, TOTP secret and API key")
        auth_token = login["data"].get("jwtToken")
        refresh_token = login["data"].get("refreshToken")
        feed_token = api.getfeedToken()
        if not auth_token or not refresh_token or not feed_token:
            raise RuntimeError("Angel One login did not return JWT/refresh/feed tokens")

        # Retain the authenticated client immediately so startup failures can
        # still perform a best-effort logout in stop().
        self._api = api
        self._auth_token = auth_token if str(auth_token).startswith("Bearer ") else f"Bearer {auth_token}"
        self._refresh_token = refresh_token
        self._feed_token = feed_token
        self._instrument_master = self._download_instrument_master()
        resolved = self._resolve_underlying_tokens(self._instrument_master)
        return api, self._auth_token, refresh_token, feed_token, resolved

    async def start(self):
        if self._runner_task is not None and not self._runner_task.done():
            return self  # already running; never create a second supervisor/socket
        self._loop = asyncio.get_running_loop()
        self._connected_event = asyncio.Event()
        self._async_stop_event = asyncio.Event()
        self._option_lock = asyncio.Lock()
        self._tick_queue = asyncio.Queue(maxsize=self._tick_queue_capacity)
        self._tick_worker_task = asyncio.create_task(self._tick_worker(), name="angelone-tick-worker")
        login_result = await asyncio.to_thread(self._login_and_resolve)
        api, auth_token, refresh_token, feed_token, token_map = login_result
        self._token_to_symbol = token_map
        from options.contract_selector import AngelOneOptionSelector
        self._option_selector = AngelOneOptionSelector(api, master_rows=self._instrument_master)
        self._option_master_task = asyncio.create_task(self._warm_option_master(),
                                                       name="angelone-option-master-warmup")
        self._runner_task = asyncio.create_task(
            self._connection_supervisor(api, auth_token, refresh_token, feed_token),
            name="angelone-websocket-supervisor",
        )
        try:
            await asyncio.wait_for(self._connected_event.wait(), timeout=25)
            self._history_task = asyncio.create_task(self._warmup_history(api), name="angelone-history-warmup")
        except asyncio.TimeoutError:
            await self.stop()
            raise RuntimeError("Angel One WebSocket did not establish within 25 seconds")
        return self

    async def _warm_option_master(self):
        try:
            await asyncio.to_thread(self._option_selector._load_master)
            logger.info("Angel One option instrument master loaded")
        except asyncio.CancelledError: raise
        except Exception as exc:
            logger.warning("Option instrument master unavailable; contract hints will be skipped",error=str(exc))
    async def select_option_contract(self, underlying: str, direction: str, spot: float):
        """Resolve and subscribe to only the selected NFO contract; never place an order."""
        if self._option_selector is None:
            return None
        if self._option_lock is None:
            option = await asyncio.to_thread(self._option_selector.select, underlying, direction, spot)
        else:
            async with self._option_lock:
                option = await asyncio.to_thread(self._option_selector.select, underlying, direction, spot)
        if not option:
            return None

        token = str(option["token"])
        self._option_token_last_used[token] = time.monotonic()
        self._option_token_last_used.move_to_end(token)
        if token not in self._option_token_to_contract:
            if len(self._option_token_to_contract) >= self._option_subscription_limit:
                oldest_token, _ = self._option_token_last_used.popitem(last=False)
                self._evict_option_token(oldest_token)
            self._option_token_to_contract[token] = option
        if self.is_connected and token not in self._subscribed_option_tokens:
            await asyncio.to_thread(self._subscribe_option_token, token)
        quote = self._option_quotes.get(token)
        if quote and (datetime.now(IST) - quote["timestamp"]).total_seconds() <= 60:
            option["premium_ltp"] = quote["price"]
            option["premium_quote_time"] = quote["timestamp"].isoformat()
        return option

    def _evict_option_token(self, token: str):
        """Unsubscribe and discard the least-recently-used option contract."""
        client = self._client
        if token in self._subscribed_option_tokens and client and self.is_connected:
            try:
                client.unsubscribe(f"nmu{len(self._subscribed_option_tokens) % 1000000:06d}",
                                   client.QUOTE,
                                   [{"exchangeType": getattr(client, "NSE_FO", 2), "tokens": [str(token)]}])
            except Exception as exc:
                logger.warning("Option unsubscribe failed during LRU eviction; reconnecting to clear stale server subscriptions",
                               token=token, error=str(exc))
                wsapp = getattr(client, "wsapp", None)
                if wsapp is not None:
                    try:
                        wsapp.close()
                    except Exception:
                        pass
        self._subscribed_option_tokens.discard(token)
        self._option_token_to_contract.pop(token, None)
        self._option_quotes.pop(token, None)
        logger.info("Evicted inactive option subscription", token=token)

    def _subscribe_option_token(self, token: str):
        """Subscribe one selected NFO contract on the live socket, if it is ready."""
        client = self._client
        if not client or not self.is_connected:
            return False
        if token in self._subscribed_option_tokens:
            return True
        wsapp = getattr(client, "wsapp", None)
        sock = getattr(wsapp, "sock", None) if wsapp else None
        if sock is None or not getattr(sock, "connected", False):
            logger.warning("Deferring option subscription until websocket reconnect", token=token)
            return False
        try:
            request_id = f"nmd{len(self._subscribed_option_tokens):06d}"
            client.subscribe(request_id, client.QUOTE,
                             [{"exchangeType": getattr(client, "NSE_FO", 2), "tokens": [str(token)]}])
            self._subscribed_option_tokens.add(token)
            logger.info("Subscribed selected NFO option contract", token=token,
                        trading_symbol=self._option_token_to_contract[token].get("trading_symbol"))
            return True
        except Exception as exc:
            logger.warning("Selected NFO option subscription failed", token=token, error=str(exc))
            return False
    def _record_dropped_tick(self):
        with self._tick_metrics_lock:
            self.dropped_ticks += 1
            dropped = self.dropped_ticks
            first_overflow = not self._tick_overflowed
            self._tick_overflowed = True
        if dropped == 1 or dropped % 100 == 0:
            logger.error("Market tick handoff overflow; ticks dropped", dropped_ticks=dropped)
        if first_overflow:
            # Missing any underlying update can corrupt its active OHLCV candle.
            # Fail closed: invalidate historical readiness and reconnect/reseed.
            self.history_warmup_complete = False
            self.history_seeded_symbols.clear()
            loop = self._loop
            if loop and not self._stop_event.is_set():
                try:
                    loop.call_soon_threadsafe(self._close_for_tick_resync)
                except RuntimeError:
                    pass

    def _close_for_tick_resync(self):
        wsapp = self._wsapp
        if wsapp is not None:
            logger.error("Closing SmartAPI socket after tick overflow; history reseed required")
            if self._client_close_reason is None:
                self._client_close_reason = "tick_overflow_resync"
            try:
                wsapp.close()
            except Exception as exc:
                logger.warning("Could not close overloaded SmartAPI socket", error=str(exc))

    def _reserve_tick_slot(self):
        """Bound loop callbacks without blocking the WebSocket read/heartbeat thread."""
        if self._stop_event.is_set():
            return False
        if self._tick_slots.acquire(blocking=False):
            with self._tick_metrics_lock:
                self._pending_tick_handoffs += 1
            return True
        self._record_dropped_tick()
        return False

    def _release_pending_handoff(self):
        with self._tick_metrics_lock:
            self._pending_tick_handoffs = max(0, self._pending_tick_handoffs - 1)

    def _enqueue_tick(self, message):
        # This method runs on the asyncio loop via call_soon_threadsafe. The
        # semaphore slot was reserved by the WebSocket thread before scheduling.
        if self._tick_queue is None:
            self._tick_slots.release()
            self._release_pending_handoff()
            return
        try:
            self._tick_queue.put_nowait(message)
        except asyncio.QueueFull:
            # Defensive only: the semaphore should make this unreachable unless
            # another producer bypasses the reservation protocol.
            self._tick_slots.release()
            self._record_dropped_tick()
        finally:
            # queue.join() alone is insufficient: callbacks may still be waiting
            # in the event loop's ready queue and have not reached asyncio.Queue.
            self._release_pending_handoff()

    async def _wait_for_tick_handoffs(self, timeout: float = 10.0):
        """Wait for reserved loop callbacks to enqueue before awaiting queue.join()."""
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            with self._tick_metrics_lock:
                pending = self._pending_tick_handoffs
            if pending == 0:
                break
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError(f"{pending} reserved WebSocket callbacks did not reach the tick queue")
            await asyncio.sleep(0.005)
        if self._tick_queue is not None:
            await asyncio.wait_for(self._tick_queue.join(), timeout=timeout)

    async def _tick_worker(self):
        """Serialize ticks; each in-flight tick owns one bounded handoff slot."""
        while not self._stop_event.is_set():
            message = await self._tick_queue.get()
            try:
                result = self.on_tick_callback(message)
                if asyncio.iscoroutine(result):
                    await result
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Market tick callback failed", error=str(exc))
            finally:
                self._tick_queue.task_done()
                self._tick_slots.release()

    @staticmethod
    def _history_error_kind(exc):
        message = str(exc).lower()
        if any(term in message for term in (
            "rate limit", "access rate", "exceeding access rate", "429", "too many requests"
        )):
            return "rate_limit"
        if any(term in message for term in ("timeout", "temporarily", "connection reset", "connection aborted")):
            return "transient"
        return "permanent"

    @staticmethod
    def _is_history_window_open(now=None):
        """Allow bounded historical recovery on any weekday, including after market close.

        Requests remain paced by request_interval_seconds and are never made on weekends.
        The 08:00–09:00-only restriction could strand a process that starts late and
        force it to wait for another trading day despite having a healthy API session.
        """
        local_now = now or datetime.now(IST)
        minute_of_day = local_now.hour * 60 + local_now.minute
        return local_now.weekday() < 5 and 8 * 60 <= minute_of_day < 24 * 60

    @staticmethod
    def _next_history_window_start(now=None):
        """Return the next weekday 08:00 IST recovery window."""
        from datetime import timedelta
        local_now = now or datetime.now(IST)
        target = local_now.replace(hour=8, minute=0, second=0, microsecond=0)
        if local_now >= target:
            target += timedelta(days=1)
        while target.weekday() >= 5:
            target += timedelta(days=1)
        return target

    @classmethod
    def _next_history_retry_at(cls, now=None, delay_minutes=15):
        """Retry a rate-limited history pass after a conservative cooldown, not tomorrow."""
        from datetime import timedelta
        local_now = now or datetime.now(IST)
        retry_at = local_now + timedelta(minutes=max(1, int(delay_minutes)))
        if cls._is_history_window_open(retry_at):
            return retry_at
        return cls._next_history_window_start(retry_at)

    @staticmethod
    def _count_valid_history_rows(rows, timeframe, now=None):
        """Count unique, valid, completed REST candles; reject malformed/live rows."""
        minutes = {"1min": 1, "5min": 5, "15min": 15, "30min": 30, "1hour": 60}.get(timeframe, 5)
        current = now or datetime.now(IST)
        current_bucket = current.replace(
            minute=(current.minute // minutes) * minutes, second=0, microsecond=0
        )
        seen = set()
        for row in rows or []:
            try:
                if len(row) < 6:
                    continue
                stamp = datetime.fromisoformat(str(row[0]).replace("Z", "+00:00"))
                stamp = stamp.replace(tzinfo=IST) if stamp.tzinfo is None else stamp.astimezone(IST)
                bucket = stamp.replace(
                    minute=(stamp.minute // minutes) * minutes, second=0, microsecond=0
                )
                if bucket >= current_bucket or bucket in seen:
                    continue
                opn, high, low, close, volume = map(float, row[1:6])
                values = (opn, high, low, close, volume)
                if not all(math.isfinite(value) for value in values):
                    continue
                if min(opn, high, low, close) <= 0 or volume < 0:
                    continue
                if high < max(opn, close, low) or low > min(opn, close, high):
                    continue
                seen.add(bucket)
            except (TypeError, ValueError, IndexError, OverflowError):
                continue
        return len(seen)

    @staticmethod
    def _history_symbol_priority(item):
        token, symbol = item
        index_names = {"NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50"}
        liquid_names = {
            "RELIANCE", "HDFCBANK", "ICICIBANK", "BHARTIARTL", "INFY",
            "TCS", "LT", "SBIN", "AXISBANK", "KOTAKBANK", "BAJFINANCE",
            "MARUTI", "M&M", "SUNPHARMA", "TITAN", "TATASTEEL",
        }
        name = str(symbol).upper()
        priority = 0 if name in index_names else 1 if name in liquid_names else 2
        return (priority, name)

    async def _warmup_history(self, api):
        """Schedule history requests pre-market and keep signals blocked until REST history is validated."""
        scheduler_started = time.monotonic()
        while not self._stop_event.is_set() and not self.history_warmup_complete:
            now = datetime.now(IST)
            if not self._is_history_window_open(now):
                next_start = self._next_history_window_start(now)
                self.history_metrics["status"] = "waiting_for_premarket"
                self.history_metrics["next_attempt_at"] = next_start.isoformat()
                self.history_metrics["elapsed_seconds"] = round(time.monotonic() - scheduler_started, 2)
                wait_seconds = max(1.0, (next_start - now).total_seconds())
                await asyncio.sleep(min(60.0, wait_seconds))
                continue

            complete = await self._warmup_history_pass(api)
            if complete or self.history_warmup_complete:
                return
            if self.history_metrics.get("status") not in {"rate_limited", "window_closed"}:
                return
            now = datetime.now(IST)
            if self.history_metrics.get("status") == "rate_limited":
                # Respect SmartAPI throttling while allowing same-day recovery.
                next_start = self._next_history_retry_at(now, delay_minutes=15)
            else:
                next_start = self._next_history_window_start(now)
            self.history_metrics["next_attempt_at"] = next_start.isoformat()
            while not self._stop_event.is_set() and not self.history_warmup_complete:
                now = datetime.now(IST)
                wait_seconds = max(1.0, (next_start - now).total_seconds())
                self.history_metrics["elapsed_seconds"] = round(time.monotonic() - scheduler_started, 2)
                if wait_seconds <= 1.0:
                    break
                await asyncio.sleep(min(60.0, wait_seconds))

    async def _restore_history_cache(self, builder, now=None):
        """Restore a validated rolling candle history from Neon before calling REST."""
        from datetime import timedelta
        from database.repository import load_market_candle_history

        current = now or datetime.now(IST)
        required_bars = max(
            30, int(settings.ema_slow), int(settings.atr_period),
            int(settings.adx_period) * 2,
        )
        since = (current - timedelta(days=10)).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        try:
            cached = await load_market_candle_history(self.symbols, since)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Durable candle cache could not be loaded; Angel One REST warm-up will continue",
                           error=str(exc))
            self.history_metrics["cache_seeded_symbols"] = 0
            return 0

        restored = 0
        for symbol in self.symbols:
            name = str(symbol).upper()
            rows = cached.get(name, [])
            valid_rows = self._count_valid_history_rows(
                rows, settings.ws_timeframe, now=current
            )
            if valid_rows < required_bars:
                continue
            builder.seed_history(name, "NSE", rows)
            history = getattr(builder, "_history", {}).get(f"{name}|NSE", ())
            if len(history) >= required_bars:
                self.history_seeded_symbols.add(name)
                restored += 1

        self.history_metrics["cache_seeded_symbols"] = restored
        if restored:
            logger.info("Restored completed candle history from Neon",
                        restored_symbols=restored, configured_symbols=len(self.symbols),
                        minimum_candles_per_symbol=required_bars)
        return restored

    async def _warmup_history_pass(self, api):
        """Run one pre-market-only, fair history pass with bounded transient retries."""
        started = time.monotonic()
        self.history_warmup_complete = False
        try:
            from datetime import timedelta
            from candles.candle_builder import get_candle_builder

            builder = get_candle_builder(settings.ws_timeframe)
            now = datetime.now(IST)
            await self._restore_history_cache(builder, now=now)
            start = (now - timedelta(days=7)).replace(hour=9, minute=15, second=0, microsecond=0)
            end = now.replace(second=0, microsecond=0)
            required_bars = max(
                30,
                int(settings.ema_slow),
                int(settings.atr_period),
                int(settings.adx_period) * 2,
            )
            symbols = sorted(list(self._token_to_symbol.items()), key=self._history_symbol_priority)
            pending = [(token, symbol) for token, symbol in symbols
                       if str(symbol).upper() not in self.history_seeded_symbols]
            failed = set()
            rate_limited = False
            window_closed = False
            self.history_metrics["status"] = "running"
            self.history_metrics["next_attempt_at"] = None
            self.history_metrics["pending_symbols"] = len(pending)
            if not pending:
                required_symbols = {str(symbol).upper() for _, symbol in symbols}
                self.history_warmup_complete = bool(required_symbols and required_symbols.issubset(self.history_seeded_symbols))
                self.history_metrics["status"] = ("complete_from_cache" if self.history_warmup_complete and self.history_metrics.get("cache_seeded_symbols", 0) else ("complete" if self.history_warmup_complete else "partial"))
                self.history_metrics["elapsed_seconds"] = round(time.monotonic() - started, 2)
                return self.history_warmup_complete
            interval = self.history_metrics["request_interval_seconds"]
            last_request_at = None
            consecutive_successes = 0

            # Every symbol gets a first attempt before any symbol receives a retry.
            # This avoids spending the entire API budget repeatedly on one throttled symbol.
            for round_number in range(3):
                next_pending = []
                for pending_index, (token, symbol) in enumerate(pending):
                    if not self._is_history_window_open():
                        window_closed = True
                        next_pending.append((token, symbol))
                        break
                    if self._stop_event.is_set():
                        self.history_metrics["pending_symbols"] = len(pending) - pending_index
                        self.history_metrics["elapsed_seconds"] = round(time.monotonic() - started, 2)
                        self.history_metrics["status"] = "stopped"
                        return False
                    if last_request_at is not None:
                        wait_for = interval - (time.monotonic() - last_request_at)
                        if wait_for > 0:
                            await asyncio.sleep(wait_for)
                    # The pacing sleep can cross the 09:00 cutoff; never dispatch late.
                    if not self._is_history_window_open():
                        window_closed = True
                        next_pending.append((token, symbol))
                        break
                    params = {
                        "exchange": "NSE",
                        "symboltoken": str(token),
                        "interval": "FIVE_MINUTE",
                        "fromdate": start.strftime("%Y-%m-%d %H:%M"),
                        "todate": end.strftime("%Y-%m-%d %H:%M"),
                    }
                    self.history_metrics["requests_total"] += 1
                    try:
                        active_api = self._api or api
                        last_request_at = time.monotonic()
                        response = await asyncio.to_thread(active_api.getCandleData, params)
                        if not isinstance(response, dict) or not response.get("status"):
                            code = response.get("errorcode") if isinstance(response, dict) else None
                            message = response.get("message") if isinstance(response, dict) else "invalid response"
                            raise RuntimeError(
                                f"Historical API rejected request: {code or 'unknown'} {message or ''}".strip()
                            )

                        rows = response.get("data") or []
                        if not rows:
                            failed.add(symbol)
                            logger.error("Historical API returned no candles; symbol remains signal-blocked",
                                         symbol=symbol)
                            continue
                        added = builder.seed_history(symbol, "NSE", rows)
                        history = getattr(builder, "_history", {}).get(f"{symbol}|NSE", ())
                        # Require a substantial REST response as well as a usable merged
                        # history. A long live-only deque must never masquerade as a REST seed.
                        valid_rest_rows = self._count_valid_history_rows(
                            rows, settings.ws_timeframe, now=datetime.now(IST)
                        )
                        valid_history = (
                            valid_rest_rows >= required_bars and len(history) >= required_bars
                        )
                        if valid_history:
                            # Persist Angel One's validated REST seed so Render restarts
                            # do not force another full historical API download.
                            try:
                                from database.repository import upsert_market_candles
                                await upsert_market_candles(symbol, "NSE", rows)
                            except asyncio.CancelledError:
                                raise
                            except Exception as cache_exc:
                                logger.warning("Historical candles could not be cached in Neon",
                                               symbol=symbol, error=str(cache_exc))
                            self.history_seeded_symbols.add(symbol)
                            self.history_metrics["last_success_at"] = datetime.now(IST).isoformat()
                            consecutive_successes += 1
                            # Recover cautiously after a run of successful requests.
                            if consecutive_successes >= 5:
                                interval = max(
                                    self.history_metrics["request_interval_seconds"],
                                    interval * 0.9,
                                )
                                consecutive_successes = 0
                            logger.info(
                                "Historical warm-up completed",
                                symbol=symbol,
                                candles_added=added,
                                valid_history_candles=len(history),
                                valid_rest_candles=valid_rest_rows,
                                retry_round=round_number + 1,
                            )
                        else:
                            consecutive_successes = 0
                            logger.warning(
                                "Historical response did not provide enough valid candles",
                                symbol=symbol,
                                candles_received=len(rows),
                                valid_history_candles=len(history),
                                valid_rest_candles=valid_rest_rows,
                                minimum_required=required_bars,
                            )
                            if round_number < 2:
                                next_pending.append((token, symbol))
                            else:
                                failed.add(symbol)

                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        consecutive_successes = 0
                        kind = self._history_error_kind(exc)
                        logger.warning(
                            "Historical warm-up request failed",
                            symbol=symbol,
                            attempt=round_number + 1,
                            error_kind=kind,
                            error=str(exc),
                        )
                        if kind == "rate_limit":
                            self.history_metrics["rate_limit_count"] += 1
                            rate_limited = True
                            self.history_metrics["status"] = "rate_limited"
                            next_pending.append((token, symbol))
                            logger.error(
                                "Historical API rate limit hit; stopping all requests until the next pre-market window",
                                symbol=symbol,
                                next_request_interval_seconds=round(interval, 2),
                            )
                            break
                        elif kind == "transient":
                            interval = max(self.history_metrics["request_interval_seconds"], min(interval * 1.25, 120.0))
                        else:
                            failed.add(symbol)

                        if kind != "permanent" and round_number < 2:
                            self.history_metrics["retry_count"] += 1
                            next_pending.append((token, symbol))
                        else:
                            failed.add(symbol)

                    self.history_metrics["pending_symbols"] = len(next_pending) + max(
                        0, len(pending) - pending_index - 1
                    )
                    self.history_metrics["elapsed_seconds"] = round(time.monotonic() - started, 2)
                    self.history_metrics["request_interval_seconds"] = round(interval, 2)
                if rate_limited or window_closed:
                    next_pending.extend(pending[pending_index + 1:])
                    self.history_metrics["pending_symbols"] = len(next_pending)
                    self.history_metrics["status"] = "rate_limited" if rate_limited else "window_closed"
                    self.history_metrics["elapsed_seconds"] = round(time.monotonic() - started, 2)
                    self.history_metrics["request_interval_seconds"] = round(interval, 2)
                    return False

                pending = next_pending
                if not pending:
                    break
                if round_number < 2:
                    # Short inter-round pause; rate-limit cooldowns are global and handled above.
                    await asyncio.sleep(min(5.0 * (2 ** round_number), 20.0))

            required_symbols = {str(symbol).upper() for _, symbol in symbols}
            seeded_symbols = {str(symbol).upper() for symbol in self.history_seeded_symbols}
            missing = sorted(required_symbols - seeded_symbols)
            self.history_metrics["failed_symbols"] = missing
            self.history_metrics["pending_symbols"] = len(missing)
            self.history_metrics["elapsed_seconds"] = round(time.monotonic() - started, 2)
            self.history_metrics["request_interval_seconds"] = round(interval, 2)
            self.history_warmup_complete = bool(required_symbols and not missing)
            self.history_metrics["status"] = "complete" if self.history_warmup_complete else "partial"
            logger.info(
                "Historical warm-up finished",
                seeded_symbols=len(seeded_symbols & required_symbols),
                configured_symbols=len(required_symbols),
                failed_symbols=missing,
                requests_total=self.history_metrics["requests_total"],
                rate_limit_count=self.history_metrics["rate_limit_count"],
                elapsed_seconds=self.history_metrics["elapsed_seconds"],
                complete=self.history_warmup_complete,
            )
            return self.history_warmup_complete
        except asyncio.CancelledError:
            self.history_warmup_complete = False
            raise
        except Exception as exc:
            self.history_warmup_complete = False
            self.history_metrics["status"] = "error"
            self.history_metrics["elapsed_seconds"] = round(time.monotonic() - started, 2)
            logger.exception("Historical warm-up aborted; signals remain blocked", error=str(exc))
            return False

    # ------------------------------------------------------------------
    # Connection diagnostics and health
    # ------------------------------------------------------------------
    @staticmethod
    def _iso(value):
        return value.isoformat() if value else None

    @staticmethod
    def _text(value):
        if isinstance(value, (bytes, bytearray)):
            return bytes(value).decode("utf-8", "replace")
        return None if value is None else str(value)

    def _reset_connection_state(self):
        """Clear per-connection state at the start of every connection cycle."""
        self._client_close_reason = None
        self._disconnect_logged = False
        self._open_mono = None
        self._subscribed_mono = None
        self._ping_mono = None
        self._pong_mono = None
        self._unanswered_since = None
        self.last_text_pong_at = None
        self.subscription_confirmed = False
        self.subscription_confirmed_via = None
        self.subscription_error = None
        self.subscribed_symbol_count = 0
        self.expected_symbol_count = len(self._token_to_symbol)
        self.connection_status = "connecting" if self.reconnect_count == 0 else "reconnecting"

    def _record_error(self, error, context: str = "websocket"):
        """Keep and log every available detail of a connection error."""
        details = {
            "type": type(error).__name__,
            "message": self._text(error),
            "repr": repr(error),
            "args": [repr(item) for item in getattr(error, "args", ())],
            "errno": getattr(error, "errno", None),
            "context": context,
            "at": datetime.now(IST).isoformat(),
        }
        tb = getattr(error, "__traceback__", None)
        if tb is not None:
            details["traceback"] = "".join(traceback.format_exception(type(error), error, tb))[-2000:]
        self.last_error = details
        logger.error(
            "Angel One WebSocket error",
            error_type=details["type"], error=details["message"], error_repr=details["repr"],
            error_args=details["args"], errno=details["errno"], context=context,
            traceback=details.get("traceback"),
        )

    def _record_disconnect(self, reason: str, code=None, message=None):
        """Record why a connection ended (including the WebSocket close frame details)."""
        message = self._text(message)
        self.last_disconnect_reason = reason
        self.last_close_code = code
        self.last_close_message = message
        self.last_disconnect_at = datetime.now(IST)
        self._disconnect_logged = True
        logger.warning(
            "Angel One WebSocket disconnected",
            disconnect_reason=reason, close_status_code=code, close_reason=message,
            reconnect_count=self.reconnect_count,
        )

    def _heartbeat_stale_reason(self, now: Optional[float] = None) -> Optional[str]:
        """Return why the current connection's heartbeat/subscription is stale, or None."""
        now = time.monotonic() if now is None else now
        if self._open_mono is None:
            return None
        if self._subscribed_mono is None:
            if now - self._open_mono > self._subscription_confirm_timeout:
                return "subscription_not_completed"
            return None
        if not self.subscription_confirmed and now - self._subscribed_mono > self._subscription_confirm_timeout:
            return "subscription_unconfirmed"
        unanswered = self._unanswered_since
        if unanswered is not None and now - unanswered > self._pong_timeout:
            return "heartbeat_timeout"
        ping = self._ping_mono
        if ping is not None and now - ping > self._heartbeat_interval * 2:
            return "heartbeat_monitor_stalled"
        return None

    def _unhealthy_reasons(self) -> list:
        reasons = []
        if self._stop_event.is_set():
            reasons.append("stopped")
        if not self.is_connected:
            reasons.append("disconnected")
        if not self.subscription_confirmed:
            reasons.append("subscription_unconfirmed")
        if self.expected_symbol_count and self.subscribed_symbol_count != self.expected_symbol_count:
            reasons.append("incomplete_subscription")
        stale = self._heartbeat_stale_reason()
        if stale and stale not in reasons:
            reasons.append(stale)
        return reasons

    @property
    def is_healthy(self) -> bool:
        """True only for an open socket with confirmed subscriptions and a fresh heartbeat."""
        return not self._unhealthy_reasons()

    def health_snapshot(self) -> dict:
        """JSON-safe WebSocket health for /ready and /health."""
        now = datetime.now(IST)

        def age(ts):
            return round(max(0.0, (now - ts).total_seconds()), 1) if ts else None

        reasons = self._unhealthy_reasons()
        return {
            "connection_status": self.connection_status,
            "connected": bool(self.is_connected),
            "healthy": not reasons,
            "unhealthy_reasons": reasons,
            "subscription_confirmed": bool(self.subscription_confirmed),
            "subscription_confirmed_via": self.subscription_confirmed_via,
            "subscribed_symbols": self.subscribed_symbol_count,
            "expected_symbols": self.expected_symbol_count,
            "last_tick_at": self._iso(self.last_tick_received_at),
            "last_tick_age_seconds": age(self.last_tick_received_at),
            "last_ping_at": self._iso(self.last_ping_sent_at),
            "last_ping_age_seconds": age(self.last_ping_sent_at),
            "last_pong_at": self._iso(self.last_text_pong_at),
            "last_pong_age_seconds": age(self.last_text_pong_at),
            "reconnect_count": self.reconnect_count,
            "session_refresh_count": self.session_refresh_count,
            "last_session_refresh_at": self._iso(self.last_session_refresh_at),
            "last_disconnect_reason": self.last_disconnect_reason,
            "last_disconnect_at": self._iso(self.last_disconnect_at),
            "last_close_code": self.last_close_code,
            "last_close_message": self.last_close_message,
            "last_error": self.last_error,
        }

    def _confirm_subscription(self, via: str):
        """Angel One has no explicit subscribe ack; confirm via post-subscribe liveness.

        Requires every batch to have been sent without error, no server error frame,
        and evidence the link is alive after subscribing (a tick or the text pong).
        """
        if self.subscription_confirmed or self.subscription_error or self._subscribed_mono is None:
            return
        if not self.expected_symbol_count or self.subscribed_symbol_count != self.expected_symbol_count:
            return
        self.subscription_confirmed = True
        self.subscription_confirmed_via = via
        self.connection_status = "connected"
        logger.info("Angel One WebSocket subscriptions confirmed", via=via,
                    symbols=self.subscribed_symbol_count)

    def _request_reconnect(self, wsapp, reason: str):
        """Controlled reconnect: remember why, mark unhealthy, close so the supervisor reconnects."""
        if self._client_close_reason is None:
            self._client_close_reason = reason
        self.is_connected = False
        self.connection_status = "reconnecting"
        logger.warning("Angel One WebSocket reconnect requested", reason=reason)
        try:
            wsapp.close()
        except Exception as exc:
            logger.warning("Could not close Angel One WebSocket for reconnect", error=str(exc))

    def _heartbeat_step(self, wsapp, now: float) -> Optional[str]:
        """One heartbeat-monitor tick: detect staleness, else send the text "ping" when due."""
        reason = self._heartbeat_stale_reason(now)
        if reason:
            return reason
        due = self._subscribed_mono is not None and (
            self._ping_mono is None or now - self._ping_mono >= self._heartbeat_interval
        )
        if due:
            try:
                wsapp.send("ping")
            except Exception as exc:
                self._record_error(exc, context="heartbeat_send")
                return "heartbeat_send_failed"
            self._ping_mono = now
            if self._unanswered_since is None:
                self._unanswered_since = now
            self.last_ping_sent_at = datetime.now(IST)
        return None

    def _heartbeat_monitor(self, wsapp, stop: threading.Event):
        while not stop.wait(self._monitor_tick):
            sock = getattr(wsapp, "sock", None)
            if sock is None or not getattr(sock, "connected", False):
                return
            try:
                reason = self._heartbeat_step(wsapp, time.monotonic())
            except Exception as exc:
                self._record_error(exc, context="heartbeat_monitor")
                reason = "heartbeat_monitor_error"
            if reason:
                self._request_reconnect(wsapp, reason)
                return

    def _backoff_delay(self, attempt: int) -> float:
        """Bounded exponential backoff with equal jitter: delay in [raw*(1-j), raw]."""
        base = max(0.5, float(getattr(settings, "ws_reconnect_base_delay", 2.0)))
        raw = min(self._max_backoff, base * (2 ** min(max(int(attempt), 0), 10)))
        factor = max(0.0, float(getattr(settings, "ws_reconnect_jitter", 1.0)))
        jitter = min(factor, 2.0) / 2.0
        return max(0.5, raw * (1.0 - jitter) + self._rng.uniform(0.0, raw * jitter))

    async def _sleep_or_stop(self, delay: float) -> bool:
        """Sleep for delay; return True if the adapter was stopped meanwhile."""
        try:
            await asyncio.wait_for(self._async_stop_event.wait(), timeout=delay)
            return True
        except asyncio.TimeoutError:
            return self._stop_event.is_set()

    async def _connection_supervisor(self, api, auth_token, refresh_token, feed_token):
        attempt = 0
        cycles = 0
        while not self._stop_event.is_set():
            if cycles:
                self.reconnect_count += 1
            cycles += 1
            connected_at = time.monotonic()
            try:
                await asyncio.to_thread(self._connect_once, auth_token, feed_token)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._record_error(exc, context="connect_cycle")
                if not self._disconnect_logged:
                    self._record_disconnect(f"connect_failed: {type(exc).__name__}: {exc}")
            self.is_connected = False
            if self._stop_event.is_set():
                break
            # A connection that stayed up (and had subscribed) for a minute resets the backoff.
            if self._subscribed_mono is not None and time.monotonic() - connected_at >= 60:
                attempt = 0
            else:
                attempt += 1
            self.connection_status = "reconnecting"
            if self._tick_overflowed:
                # Drain callbacks already accepted before resetting state. Any
                # completed bars emitted during this drain are suppressed because
                # history_warmup_complete was invalidated at overflow time.
                resync_succeeded = False
                try:
                    await self._wait_for_tick_handoffs()
                    # The initial warm-up may still be running when the feed
                    # overflows. Cancel it before starting a single authoritative
                    # post-gap seed to avoid concurrent history/VWAP mutations.
                    history_task = self._history_task
                    if history_task and not history_task.done():
                        history_task.cancel()
                        try:
                            await history_task
                        except asyncio.CancelledError:
                            pass
                    from candles.candle_builder import get_candle_builder
                    builder = get_candle_builder(settings.ws_timeframe)
                    builder.reset_live_state(self._token_to_symbol.values(), "NSE")
                    active_api = self._api or api
                    # Schedule (do not await) history recovery so the socket
                    # supervisor can reconnect immediately, including during market hours.
                    self._history_task = asyncio.create_task(
                        self._warmup_history(active_api),
                        name="angelone-history-warmup-rescheduled",
                    )
                    with self._tick_metrics_lock:
                        self._tick_overflowed = False
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error("Post-overflow candle reset/history reseed failed", error=str(exc))
                    self.history_warmup_complete = False
                    self.history_seeded_symbols.clear()
                # The queue overflow is resolved by draining accepted callbacks,
                # resetting live candle state, and reconnecting. History recovery is
                # asynchronous; readiness remains false until the REST seed completes.
                self.history_warmup_complete = False
                self.history_seeded_symbols.clear()
                logger.warning("WebSocket feed reset; history reseed scheduled and signals remain blocked")
            if self._stop_event.is_set():
                break
            delay = self._backoff_delay(max(attempt - 1, 0))
            logger.warning("Angel One WebSocket ended; refreshing session before reconnect",
                           delay_seconds=round(delay, 1), attempt=attempt,
                           last_disconnect_reason=self.last_disconnect_reason)
            if await self._sleep_or_stop(delay):
                break
            refresh_failures = 0
            while not self._stop_event.is_set():
                try:
                    api, auth_token, refresh_token, feed_token = await asyncio.wait_for(
                        asyncio.to_thread(self._refresh_session, api, refresh_token),
                        timeout=self._session_refresh_timeout,
                    )
                    self._api, self._auth_token = api, auth_token
                    self._refresh_token, self._feed_token = refresh_token, feed_token
                    if self._option_selector is not None:
                        self._option_selector.api = api
                    self.session_refresh_count += 1
                    self.last_session_refresh_at = datetime.now(IST)
                    break
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    refresh_failures += 1
                    self._record_error(exc, context="session_refresh")
                    logger.error("Angel One session refresh failed", error=str(exc),
                                 failures=refresh_failures)
                    if refresh_failures >= self._max_refresh_failures:
                        # The refresh API may be failing independently of the feed; try the
                        # existing tokens rather than staying disconnected indefinitely.
                        logger.warning("Session refresh keeps failing; reconnecting with existing tokens",
                                       failures=refresh_failures)
                        break
                    if await self._sleep_or_stop(self._backoff_delay(refresh_failures - 1)):
                        break

    def _refresh_session(self, api, refresh_token):
        """Renew JWT/feed token with SmartAPI's documented refresh-token flow."""
        if not api or not refresh_token:
            raise RuntimeError("Angel One refresh token is unavailable")
        try:
            response = api.generateToken(refresh_token)
            data = response.get("data") if isinstance(response, dict) else None
            if not response or not response.get("status") or not isinstance(data, dict):
                code = response.get("errorcode") if isinstance(response, dict) else None
                message = response.get("message") if isinstance(response, dict) else "invalid response"
                raise RuntimeError(f"Angel One generateToken failed: {code or 'unknown'} {message or ''}".strip())
            raw_jwt = data.get("jwtToken")
            next_refresh = data.get("refreshToken") or refresh_token
            feed_token = data.get("feedToken") or api.getfeedToken()
            if not raw_jwt or not feed_token:
                raise RuntimeError("Angel One generateToken omitted JWT/feed token")
            if hasattr(api, "setRefreshToken"):
                api.setRefreshToken(next_refresh)
            auth_token = str(raw_jwt)
            if not auth_token.startswith("Bearer "):
                auth_token = f"Bearer {auth_token}"
            logger.info("Angel One session renewed using refresh token")
            return api, auth_token, next_refresh, feed_token
        except Exception as refresh_error:
            error_text = str(refresh_error).lower()
            refresh_rejected = any(term in error_text for term in (
                "ab8050", "ab8051", "invalid refresh", "refresh token expired", "refresh token is invalid"
            ))
            if not refresh_rejected:
                raise
            logger.warning("Angel One refresh token was rejected; attempting TOTP recovery",
                           error=str(refresh_error))
            from SmartApi import SmartConnect
            import pyotp
            replacement_api = SmartConnect(api_key=settings.market_data_api_key)
            totp = pyotp.TOTP(settings.angelone_totp_secret).now()
            login = replacement_api.generateSession(settings.angelone_client_code, settings.angelone_pin, totp)
            if not login or not login.get("status") or not login.get("data"):
                raise RuntimeError("Angel One refresh and TOTP recovery both failed") from refresh_error
            data = login["data"]
            raw_jwt = data.get("jwtToken")
            next_refresh = data.get("refreshToken")
            feed_token = data.get("feedToken") or replacement_api.getfeedToken()
            if not raw_jwt or not next_refresh or not feed_token:
                raise RuntimeError("Angel One TOTP recovery omitted session tokens")
            auth_token = str(raw_jwt)
            if not auth_token.startswith("Bearer "):
                auth_token = f"Bearer {auth_token}"
            return replacement_api, auth_token, next_refresh, feed_token

    def _connect_once(self, auth_token, feed_token):
        from SmartApi.smartWebSocketV2 import SmartWebSocketV2

        # Never allow two simultaneous sockets (duplicate ticks would corrupt candles).
        if not self._connect_lock.acquire(blocking=False):
            raise RuntimeError("Angel One WebSocket connection already active; refusing to open a second socket")
        heartbeat_stop = threading.Event()
        watchdog = None
        try:
            self._reset_connection_state()
            # SDK's default connect() disables TLS verification. Override it to require
            # trusted certificates while preserving the SDK binary packet decoder.
            client = SmartWebSocketV2(
                auth_token, settings.market_data_api_key,
                settings.angelone_client_code, feed_token,
                max_retry_attempt=0,
            )
            self._client = client
            conn = {"opened": False, "subscribed": False}

            def cancel_watchdog():
                if watchdog is not None:
                    watchdog.cancel()

            def handle_text_frame(wsapp, text):
                try:
                    parsed = json.loads(text)
                except (ValueError, TypeError):
                    logger.debug("Angel One WebSocket text frame received", data=text[:120])
                    return
                if isinstance(parsed, dict) and (parsed.get("errorCode") or parsed.get("errorMessage")
                                                 or parsed.get("error")):
                    self._record_error(RuntimeError(f"server error frame: {text[:300]}"),
                                       context="server_frame")
                    if not self.subscription_confirmed:
                        self.subscription_error = text[:300]
                        self._request_reconnect(wsapp, "subscription_error_frame")
                else:
                    logger.debug("Angel One WebSocket text frame received", data=text[:120])

            def on_open(wsapp):
                # The SDK's subscribe() sends through client.wsapp. Explicitly bind the
                # callback socket before sending to avoid a NoneType.send race.
                if conn["opened"]:
                    logger.warning("Duplicate WebSocket open callback ignored; no re-subscription")
                    return
                conn["opened"] = True
                cancel_watchdog()
                try:
                    client.wsapp = wsapp
                    self._open_mono = time.monotonic()
                    self.last_text_pong_at = None
                    self.connection_status = "subscribing"
                    threading.Thread(target=self._heartbeat_monitor, args=(wsapp, heartbeat_stop),
                                     name="angelone-text-heartbeat", daemon=True).start()
                    sock = getattr(wsapp, "sock", None)
                    if sock is None or not getattr(sock, "connected", False):
                        raise RuntimeError("WebSocket transport is not ready for subscriptions")
                    tokens = list(dict.fromkeys(self._token_to_symbol.keys()))
                    if not tokens:
                        raise RuntimeError("No resolved NSE underlying tokens to subscribe")
                    self.expected_symbol_count = len(tokens)
                    subscribed = 0
                    for offset in range(0, len(tokens), 50):
                        chunk = tokens[offset:offset + 50]
                        client.subscribe(f"nmx{offset:06d}", client.QUOTE,
                                         [{"exchangeType": client.NSE_CM, "tokens": chunk}])
                        subscribed += len(chunk)
                    option_tokens = list(self._option_token_to_contract.keys())
                    self._subscribed_option_tokens.clear()
                    for offset in range(0, len(option_tokens), 50):
                        chunk = option_tokens[offset:offset + 50]
                        try:
                            client.subscribe(f"nmo{offset:06d}", client.QUOTE,
                                             [{"exchangeType": getattr(client, "NSE_FO", 2), "tokens": chunk}])
                            self._subscribed_option_tokens.update(chunk)
                        except Exception as exc:
                            logger.warning("NFO option subscription batch failed; underlying feed will remain active",
                                           batch_offset=offset, error=str(exc))
                    self.subscribed_symbol_count = subscribed
                    conn["subscribed"] = True
                    self._subscribed_mono = time.monotonic()
                    self.connection_status = "subscribed_unconfirmed"
                    self.is_connected = True
                    self.last_connected_at = datetime.now(IST)
                    if self._loop and self._connected_event:
                        self._loop.call_soon_threadsafe(self._connected_event.set)
                    logger.info("Angel One WebSocket subscribed", token_count=len(tokens),
                                subscription_batches=(len(tokens) + 49) // 50, mode="QUOTE",
                                confirmation="pending")
                except Exception as exc:
                    self.is_connected = False
                    self._record_error(exc, context="subscription")
                    logger.exception("Angel One subscription failed; closing socket for clean reconnect",
                                     error=str(exc))
                    self._request_reconnect(wsapp, f"subscription_failed: {type(exc).__name__}")

            def on_data(wsapp, packet):
                try:
                    token = str(packet.get("token") or "")
                    raw_price = packet.get("last_traded_price")
                    if raw_price is None:
                        return
                    # SmartAPI price fields are encoded in paise for both NSE and NFO.
                    price = float(raw_price) / 100.0
                    if (not self.subscription_confirmed and
                            (token in self._token_to_symbol or token in self._option_token_to_contract)):
                        self._confirm_subscription("tick")
                    if token in self._option_token_to_contract:
                        self._option_quotes[token] = {"price": price, "timestamp": datetime.now(IST)}
                        return
                    symbol = self._token_to_symbol.get(token)
                    if not symbol:
                        return
                    raw_ts = packet.get("exchange_timestamp")
                    timestamp = datetime.fromtimestamp(float(raw_ts) / 1000.0, tz=IST) if raw_ts else datetime.now(IST)

                    # last_traded_quantity is the size of the most recent trade, not
                    # a per-update volume increment. Reusing it on every quote update
                    # double-counts volume and corrupts VWAP/RVOL. Use the cumulative
                    # session volume field and convert it to a monotonic delta.
                    raw_cumulative = packet.get("volume_trade_for_the_day")
                    quantity = 0
                    if raw_cumulative is not None:
                        cumulative = max(0, int(float(raw_cumulative)))
                        session_day = timestamp.date()
                        previous = self._daily_volume_by_token.get(token)
                        if previous is not None and previous[0] == session_day and cumulative >= previous[1]:
                            quantity = cumulative - previous[1]
                        # First observation of a session (or a vendor counter reset)
                        # establishes a baseline; it is not treated as a fresh trade.
                        self._daily_volume_by_token[token] = (session_day, cumulative)

                    payload = {
                        "symbol": symbol, "exchange": "NSE", "price": price,
                        "quantity": quantity, "timestamp": timestamp.isoformat(),
                    }
                    msg = WebSocketMessage(payload)
                    self.last_tick_received_at = datetime.now(IST)
                    if self._loop and self._tick_queue is not None:
                        # Reserve before call_soon_threadsafe: asyncio's ready queue
                        # is otherwise unbounded even when _tick_queue has maxsize.
                        if not self._reserve_tick_slot():
                            return
                        try:
                            self._loop.call_soon_threadsafe(self._enqueue_tick, msg)
                        except RuntimeError:
                            # The event loop may be closing during service shutdown.
                            self._tick_slots.release()
                            self._release_pending_handoff()
                            return
                except Exception as exc:
                    logger.warning("Angel One tick normalization failed", error=str(exc))

            def on_data_frame(wsapp, data, data_type, continue_flag):
                # The official SDK decodes binary ticks but ignores text frames.
                # Capture the documented text-pong response and pass binary packets
                # through the SDK's packet decoder unchanged.
                if data_type == websocket.ABNF.OPCODE_TEXT:
                    text = (self._text(data) or "").strip()
                    if text.lower() == "pong":
                        self.last_text_pong_at = datetime.now(IST)
                        self._pong_mono = time.monotonic()
                        self._unanswered_since = None
                        if self._subscribed_mono is not None and self._pong_mono >= self._subscribed_mono:
                            self._confirm_subscription("pong")
                    else:
                        handle_text_frame(wsapp, text)
                    return
                client._on_data(wsapp, data, data_type, continue_flag)

            def on_close_event(wsapp, code=None, message=None):
                # Idempotent: invoked by the WebSocketApp close callback (which carries the
                # close status code/reason) and again by the SDK's own close hook.
                heartbeat_stop.set()
                cancel_watchdog()
                self.is_connected = False
                self.subscription_confirmed = False
                self.subscribed_symbol_count = 0
                self._subscribed_option_tokens.clear()
                stopping = self._stop_event.is_set()
                self.connection_status = "stopped" if stopping else "disconnected"
                if self._disconnect_logged and code is None and message is None:
                    return
                if self._client_close_reason:
                    reason = self._client_close_reason
                elif stopping:
                    reason = "shutdown"
                elif code is None and message is None:
                    reason = "connection_lost_without_close_frame"
                else:
                    reason = f"server_closed code={code} reason={self._text(message)!r}"
                self._record_disconnect(reason, code, message)

            def on_close(wsapp, *args):
                on_close_event(wsapp)

            def ws_on_close(wsapp, close_status_code=None, close_msg=None):
                # Do not discard the close arguments: record them first.
                on_close_event(wsapp, close_status_code, close_msg)
                try:
                    client._on_close(wsapp)
                except Exception as exc:
                    logger.debug("SDK close hook raised", error=str(exc))

            def on_error(wsapp, *args):
                # Reached through the SDK's own error hook; details were captured in ws_on_error.
                sock = getattr(wsapp, "sock", None)
                if sock is None or not getattr(sock, "connected", False):
                    self.is_connected = False

            def ws_on_error(wsapp, error):
                self._record_error(error, context="websocket")
                sock = getattr(wsapp, "sock", None)
                if sock is None or not getattr(sock, "connected", False):
                    self.is_connected = False
                try:
                    client._on_error(wsapp, error)
                except Exception as exc:
                    logger.debug("SDK error hook raised", error=str(exc))

            client.on_open = on_open
            client.on_data = on_data
            client.on_error = on_error
            client.on_close = on_close

            headers = {
                "Authorization": auth_token,
                "x-api-key": settings.market_data_api_key,
                "x-client-code": settings.angelone_client_code,
                "x-feed-token": feed_token,
            }
            app = websocket.WebSocketApp(
                client.ROOT_URI,
                header=headers,
                on_open=client._on_open,
                on_error=ws_on_error,
                on_close=ws_on_close,
                on_data=on_data_frame,
                on_ping=client._on_ping,
                on_pong=client._on_pong,
            )
            self._wsapp = app

            def on_connect_timeout():
                if not conn["opened"] and not self._stop_event.is_set():
                    logger.error("Angel One WebSocket did not open in time",
                                 timeout_seconds=self._connect_timeout)
                    self._request_reconnect(app, "connect_timeout")

            watchdog = threading.Timer(self._connect_timeout, on_connect_timeout)
            watchdog.daemon = True
            watchdog.start()
            app.run_forever(
                sslopt={"cert_reqs": ssl.CERT_REQUIRED, "check_hostname": True},
                ping_interval=10,
                ping_timeout=5,
            )
        finally:
            heartbeat_stop.set()
            if watchdog is not None:
                watchdog.cancel()
            self.is_connected = False
            self.subscription_confirmed = False
            if not self._disconnect_logged:
                self._record_disconnect(self._client_close_reason or "run_forever_returned")
            self.connection_status = "stopped" if self._stop_event.is_set() else "disconnected"
            self._connect_lock.release()

    async def stop(self):
        self._stop_event.set()
        for task in (self._history_task, self._tick_worker_task, self._option_master_task):
            if task and not task.done():
                task.cancel()
                try: await task
                except asyncio.CancelledError: pass
        if self._async_stop_event:
            self._async_stop_event.set()
        app = self._wsapp
        if app:
            try:
                app.close()
            except Exception as exc:
                logger.warning("Angel One WebSocket close failed", error=str(exc))
        task = self._runner_task
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        api_to_logout, self._api = self._api, None
        if api_to_logout is not None:
            try:
                await asyncio.to_thread(api_to_logout.terminateSession, settings.angelone_client_code)
                logger.info("Angel One session logout completed")
            except Exception as exc:
                logger.warning("Angel One session logout failed during shutdown", error=str(exc))
        self.is_connected = False
        self.connection_status = "stopped"
