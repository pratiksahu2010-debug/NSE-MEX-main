from datetime import datetime
from zoneinfo import ZoneInfo

from candles.candle_builder import CandleBuilder
from strategies.momentum_explosion import MomentumExplosionStrategy
from indicators.adx_di import calculate_adx
from indicators.relative_volume import RelativeVolumeCalculator, calculate_rvol
from notifications.telegram import TelegramRateLimiter
import asyncio
import numpy as np

IST = ZoneInfo("Asia/Kolkata")


def test_boundary_tick_closes_previous_bar_before_new_tick_is_added():
    builder = CandleBuilder("5min")
    builder.process_tick("RELIANCE", "NSE", 100.0, 2, datetime(2026, 12, 15, 9, 15, tzinfo=IST))
    builder.process_tick("RELIANCE", "NSE", 100.4, 3, datetime(2026, 12, 15, 9, 19, tzinfo=IST))

    completed = builder.process_tick(
        "RELIANCE", "NSE", 101.0, 7, datetime(2026, 12, 15, 9, 20, tzinfo=IST)
    )

    assert completed is not None
    assert completed["open"] == 100.0
    assert completed["close"] == 100.4
    assert completed["volume"] == 5
    assert completed["timestamp"].minute == 15

    # The boundary tick is the first tick of the next bar, not lost or merged.
    next_completed = builder.process_tick(
        "RELIANCE", "NSE", 102.0, 1, datetime(2026, 12, 15, 9, 25, tzinfo=IST)
    )
    assert next_completed is not None
    assert next_completed["open"] == 101.0
    assert next_completed["close"] == 101.0
    assert next_completed["volume"] == 7
    builder.process_tick(
        "RELIANCE", "NSE", 103.0, 2, datetime(2026, 12, 15, 9, 29, tzinfo=IST)
    )
    third_completed = builder.process_tick(
        "RELIANCE", "NSE", 104.0, 1, datetime(2026, 12, 15, 9, 30, tzinfo=IST)
    )
    assert third_completed is not None
    assert third_completed["open"] == 102.0
    assert third_completed["close"] == 103.0
    assert third_completed["volume"] == 3


def test_strategy_emits_grade_a_for_directional_expansion_and_deduplicates():
    strategy = MomentumExplosionStrategy()
    candle = {
        "symbol": "RELIANCE",
        "exchange": "NSE",
        "timestamp": datetime(2026, 12, 15, 10, 15, tzinfo=IST),
        "open": 100.0,
        "high": 106.0,
        "low": 100.0,
        "close": 105.0,
        "volume": 1000,
        "ema9": 104.0,
        "ema21": 103.0,
        "adx": 28.0,
        "previous_adx": 27.0,
        "plus_di": 30.0,
        "minus_di": 15.0,
        "atr": 3.5,
        "rvol": 2.2,
        "vwap": 102.0,
        "true_range": 6.0,
        "close_position_pct": 83.3333,
    }

    result = strategy.evaluate_candle(candle)
    assert result is not None
    assert result.grade == "A"
    assert result.signal_type == "CALL"
    assert strategy.evaluate_candle(candle) is None


def test_strategy_emits_grade_b_put_with_bearish_confirmations():
    strategy = MomentumExplosionStrategy()
    candle = {
        "symbol": "TCS",
        "exchange": "NSE",
        "timestamp": datetime(2026, 12, 15, 10, 20, tzinfo=IST),
        "open": 109.0,
        "high": 110.0,
        "low": 100.0,
        "close": 100.5,
        "volume": 800,
        "ema9": 99.0,
        "ema21": 100.0,
        "adx": 23.0,
        "previous_adx": 22.5,
        "plus_di": 12.0,
        "minus_di": 26.0,
        "atr": 8.0,
        "rvol": 1.7,
        "vwap": 101.0,
        "true_range": 10.0,
        "close_position_pct": 5.0,
    }

    result = strategy.evaluate_candle(candle)
    assert result is not None
    assert result.grade == "B"
    assert result.signal_type == "PUT"


def test_strategy_rejects_missing_indicator_warmup_values():
    strategy = MomentumExplosionStrategy()
    candle = {"symbol": "INFY", "exchange": "NSE", "timestamp": datetime(2026, 12, 15, 10, 15, tzinfo=IST)}
    assert strategy.evaluate_candle(candle) is None


def test_wilder_adx_is_not_available_before_full_seed_and_di_is_directional():
    closes = np.linspace(100.0, 140.0, 40)
    highs = closes + 1.0
    lows = closes - 1.0
    adx, plus_di, minus_di = calculate_adx(highs, lows, closes, period=14)

    assert np.isnan(adx[26])
    assert np.isfinite(adx[27])
    assert adx[27] > 90.0
    assert plus_di[-1] > minus_di[-1]


def test_rvol_calculates_before_adding_current_volume():
    calculator = RelativeVolumeCalculator(window_size=20, time_bucket_minutes=30, minimum_samples=3)
    calculator.add_volume(datetime(2026, 12, 15, 9, 15, tzinfo=IST), 100, symbol="RELIANCE")
    calculator.add_volume(datetime(2026, 12, 15, 9, 16, tzinfo=IST), 100, symbol="RELIANCE")
    calculator.add_volume(datetime(2026, 12, 15, 9, 17, tzinfo=IST), 100, symbol="RELIANCE")

    value = calculate_rvol(
        calculator, datetime(2026, 12, 15, 9, 18, tzinfo=IST), 200, symbol="RELIANCE"
    )
    assert value == 2.0


def test_telegram_rate_limiter_initializes_chat_window():
    limiter = TelegramRateLimiter(max_rate=100, group_max_rate=20, group_seconds=60)

    async def exercise():
        await limiter.wait_if_needed("-10012345")

    asyncio.run(exercise())
    assert limiter._message_count["-10012345"] == 1
    assert "-10012345" in limiter._last_reset



def test_candle_builder_ignores_out_of_order_tick_within_active_bar():
    builder = CandleBuilder("5min")
    builder.process_tick("RELIANCE", "NSE", 100.0, 10, datetime(2026, 12, 15, 9, 15, 10, tzinfo=IST))
    builder.process_tick("RELIANCE", "NSE", 102.0, 5, datetime(2026, 12, 15, 9, 16, tzinfo=IST))
    # Late packet must not rewind the close or add stale volume.
    builder.process_tick("RELIANCE", "NSE", 99.0, 50, datetime(2026, 12, 15, 9, 15, 30, tzinfo=IST))
    completed = builder.process_tick("RELIANCE", "NSE", 103.0, 1, datetime(2026, 12, 15, 9, 20, tzinfo=IST))
    assert completed is not None
    assert completed["close"] == 102.0
    assert completed["volume"] == 15


def test_strategy_applies_four_completed_candle_cooldown():
    strategy = MomentumExplosionStrategy()
    base = {
        "symbol": "RELIANCE", "exchange": "NSE",
        "open": 100.0, "high": 106.0, "low": 100.0, "close": 105.0,
        "volume": 1000, "ema9": 104.0, "ema21": 103.0,
        "adx": 28.0, "previous_adx": 27.0, "plus_di": 30.0, "minus_di": 15.0,
        "atr": 3.5, "rvol": 2.2, "vwap": 102.0,
        "true_range": 6.0, "close_position_pct": 83.3333,
    }
    first = dict(base, timestamp=datetime(2026, 12, 15, 10, 15, tzinfo=IST))
    assert strategy.evaluate_candle(first) is not None
    for minute in (20, 25, 30, 35):
        next_bar = dict(base, timestamp=datetime(2026, 12, 15, 10, minute, tzinfo=IST))
        assert strategy.evaluate_candle(next_bar) is None
    eligible = dict(base, timestamp=datetime(2026, 12, 15, 10, 40, tzinfo=IST))
    assert strategy.evaluate_candle(eligible) is not None


def test_historical_seed_warms_indicator_history_without_emitting_alerts():
    builder = CandleBuilder("5min")
    rows = []
    for index in range(35):
        total_minutes = 9 * 60 + 15 + index * 5
        stamp = datetime(2026, 12, 14, total_minutes // 60, total_minutes % 60, tzinfo=IST).isoformat()
        price = 100.0 + index
        rows.append([stamp, price, price + 1, price - 1, price + 0.5, 1000])
    assert builder.seed_history("RELIANCE", "NSE", rows) == 35
    assert len(builder._history["RELIANCE|NSE"]) == 35
    builder.process_tick("RELIANCE", "NSE", 140.0, 100, datetime(2026, 12, 15, 9, 15, tzinfo=IST))
    completed = builder.process_tick("RELIANCE", "NSE", 141.0, 100, datetime(2026, 12, 15, 9, 20, tzinfo=IST))
    assert completed is not None
    assert completed["ema9"] is not None
    assert completed["adx"] is not None
    assert completed["rvol"] is not None


from options.contract_selector import normalize_strike, parse_expiry


def test_option_contract_selector_normalizes_scrip_master_strikes_and_expiries():
    assert normalize_strike("2250000") == 22500.0
    assert normalize_strike("22500.0") == 22500.0
    assert parse_expiry("31DEC2026").isoformat() == "2026-12-31"
    assert parse_expiry("2026-12-31").isoformat() == "2026-12-31"


from database.outcomes import resolve_signal_exit


def test_outcome_resolution_uses_stop_first_when_stop_and_target_share_bar():
    reason, price = resolve_signal_exit("CALL", 100.0, 106.0, 97.0, 98.0, 104.0, 106.0)
    assert reason == "SL"
    assert price == 98.0


def test_outcome_resolution_handles_opening_gap_and_put_direction():
    reason, price = resolve_signal_exit("CALL", 107.0, 108.0, 105.0, 98.0, 104.0, 106.0)
    assert (reason, price) == ("TP2", 107.0)
    reason, price = resolve_signal_exit("PUT", 100.0, 103.0, 94.0, 105.0, 96.0, 94.0)
    assert (reason, price) == ("TP1", 96.0)


def test_history_seed_does_not_double_count_live_completed_bar_vwap():
    from datetime import timedelta

    builder = CandleBuilder("5min")
    now = datetime.now(IST)
    current_bucket = now.replace(minute=(now.minute // 5) * 5, second=0, microsecond=0)
    live_bar_start = current_bucket - timedelta(minutes=10)

    # This bar has already contributed 100 shares to the live session VWAP.
    builder.process_tick("RELIANCE", "NSE", 100.0, 100, live_bar_start)
    builder.process_tick("RELIANCE", "NSE", 101.0, 0, live_bar_start + timedelta(minutes=5))

    earlier = live_bar_start - timedelta(minutes=5)
    rows = [
        [earlier.isoformat(), 89.0, 91.0, 88.0, 90.0, 50],
        [live_bar_start.isoformat(), 99.0, 101.0, 98.0, 100.0, 100],
    ]
    assert builder.seed_history("RELIANCE", "NSE", rows) == 1  # only the pre-live bar is newly seeded

    vwap_state = builder._vwap["RELIANCE|NSE"]
    # Add the older REST bar (typical price 89.67 x 50), but not the live bar again.
    expected_pv = ((91.0 + 88.0 + 90.0) / 3.0) * 50 + 100.0 * 100
    assert vwap_state["volume"] == 150
    assert abs(vwap_state["pv"] - expected_pv) < 1e-6


def test_signal_history_gate_requires_completed_warmup_and_symbol_seed():
    from main import _has_seeded_history

    class Client:
        history_warmup_complete = False
        history_seeded_symbols = {"RELIANCE"}

    client = Client()
    assert not _has_seeded_history(client, "RELIANCE")
    client.history_warmup_complete = True
    assert _has_seeded_history(client, "RELIANCE")
    assert not _has_seeded_history(client, "TCS")
    assert not _has_seeded_history(None, "RELIANCE")
