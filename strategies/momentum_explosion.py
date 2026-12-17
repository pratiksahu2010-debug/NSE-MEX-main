"""Non-repainting NSE 5-minute momentum explosion strategy.

Consumes indicator values computed from closed candles by CandleBuilder.
No placeholder/single-bar approximations and no live order execution.
"""
from typing import List, Optional
import structlog
from config import settings

logger = structlog.get_logger(__name__)


class SignalGradeResult:
    def __init__(self, grade: str, signal_type: str, reasons: List[str],
                 adx: float, plus_di: float, minus_di: float, rvol: float,
                 atr: float, true_range: float, close_position: float,
                 vwap: float, ema9: float, ema21: float):
        self.grade = grade
        self.signal_type = signal_type
        self.reasons = reasons
        self.adx = float(adx)
        self.plus_di = float(plus_di)
        self.minus_di = float(minus_di)
        self.rvol = float(rvol)
        self.atr = float(atr)
        self.true_range = float(true_range)
        self.close_position = float(close_position)
        self.vwap = float(vwap)
        self.ema9 = float(ema9)
        self.ema21 = float(ema21)


class MomentumExplosionStrategy:
    """Grade A strict momentum expansion; Grade B practical early momentum."""

    def __init__(self):
        self._last_adx = {}
        self._last_signal_candle = {}
        self._last_direction = {}
        self._bar_index = {}
        self._last_signal_bar = {}
        self._last_signal_ts = {}

    def evaluate_candle(self, candle: dict, prev_candle: Optional[dict] = None) -> Optional[SignalGradeResult]:
        symbol = str(candle.get("symbol") or "")
        exchange = str(candle.get("exchange") or "")
        key = f"{symbol}|{exchange}"
        ts = candle.get("timestamp")
        if not symbol or not ts:
            return None

        # All values must come from a finalized candle and adequate warm-up.
        required = ("close", "high", "low", "open", "volume", "ema9", "ema21",
                    "adx", "plus_di", "minus_di", "atr", "rvol", "vwap", "true_range")
        if any(candle.get(k) is None for k in required):
            return None

        try:
            close = float(candle["close"])
            high = float(candle["high"])
            low = float(candle["low"])
            ema9, ema21 = float(candle["ema9"]), float(candle["ema21"])
            adx, plus_di, minus_di = float(candle["adx"]), float(candle["plus_di"]), float(candle["minus_di"])
            atr, rvol, vwap, tr = float(candle["atr"]), float(candle["rvol"]), float(candle["vwap"]), float(candle["true_range"])
            close_pos = float(candle.get("close_position_pct", 50.0))
        except (TypeError, ValueError, OverflowError):
            return None

        if not all(map(lambda x: x == x and abs(x) != float("inf"),
                       (close, high, low, ema9, ema21, adx, plus_di, minus_di, atr, rvol, vwap, tr, close_pos))):
            return None
        if close <= 0 or atr <= 0 or high < low or tr <= 0 or rvol <= 0:
            return None

        # Trading session times are interpreted in exchange-local (IST) time.
        if hasattr(ts, "astimezone"):
            from zoneinfo import ZoneInfo
            ts = ts.astimezone(ZoneInfo(settings.timezone)) if ts.tzinfo else ts.replace(tzinfo=ZoneInfo(settings.timezone))
        candle_time = ts.time() if hasattr(ts, "time") else ts
        if not (settings.core_signal_start <= candle_time <= settings.core_signal_end):
            return None

        previous_adx = candle.get("previous_adx")
        if previous_adx is None:
            previous_adx = self._last_adx.get(key)
        adx_rising = previous_adx is not None and adx > float(previous_adx)
        # Update state on every evaluated bar, not only when a signal occurs.
        self._last_adx[key] = adx

        # Count each valid completed candle so cooldown is based on bars, not wall time.
        self._bar_index[key] = self._bar_index.get(key, 0) + 1
        current_bar_index = self._bar_index[key]

        bullish = ema9 > ema21 and close > vwap and plus_di > minus_di
        bearish = ema9 < ema21 and close < vwap and minus_di > plus_di
        if not (bullish or bearish):
            return None
        direction = "CALL" if bullish else "PUT"
        if close_pos >= 100.0:
            close_pos = 100.0
        if close_pos <= 0.0:
            close_pos = 0.0

        # Require candle close near its directional extreme.
        close_limit_a = float(settings.close_position_pct_a)
        close_limit_b = float(settings.close_position_pct_b)
        strong_close = (close_pos >= 100.0 - close_limit_a) if bullish else (close_pos <= close_limit_a)
        acceptable_close = (close_pos >= 100.0 - close_limit_b) if bullish else (close_pos <= close_limit_b)

        grade = None
        if (adx >= settings.adx_threshold_a and adx_rising and
                rvol >= settings.rvol_threshold_a and
                tr >= settings.atr_multiplier_a * atr and strong_close):
            grade = "A"
        elif (adx >= settings.adx_threshold_b and adx_rising and
              rvol >= settings.rvol_threshold_b and
              tr >= settings.atr_multiplier_b * atr and acceptable_close):
            grade = "B"
        if grade is None:
            return None

        # Enforce a symbol-level cooldown to avoid repeated alerts and rapid
        # direction flips during the same momentum burst. Four intervening
        # completed candles are skipped by default.
        last_signal_bar = self._last_signal_bar.get(key)
        if (last_signal_bar is not None and
                current_bar_index - last_signal_bar <= settings.signal_cooldown_candles):
            return None

        # Prevent repeated same-direction alerting on identical candle timestamps.
        signal_key = (key, direction, grade)
        if self._last_signal_candle.get(signal_key) == ts:
            return None
        self._last_signal_candle[signal_key] = ts
        self._last_signal_bar[key] = current_bar_index
        self._last_signal_ts[key] = ts

        reasons = [
            f"EMA{settings.ema_fast}/{settings.ema_slow} aligned {'bullishly' if bullish else 'bearishly'}",
            f"Close {'above' if bullish else 'below'} intraday VWAP",
            f"ADX {adx:.1f} meets grade threshold and is rising",
            f"{'+DI' if bullish else '-DI'} directional confirmation ({plus_di:.1f}/{minus_di:.1f})",
            f"RVOL {rvol:.2f} meets grade threshold",
            f"True Range {tr:.2f} >= {settings.atr_multiplier_a if grade == 'A' else settings.atr_multiplier_b:.2f} x ATR {atr:.2f}",
            f"Close position {close_pos:.1f}% confirms directional candle extreme",
        ]
        logger.info("Momentum signal qualified", symbol=symbol, direction=direction,
                    grade=grade, adx=adx, rvol=rvol, timestamp=str(ts))
        return SignalGradeResult(grade, direction, reasons, adx, plus_di, minus_di,
                                 rvol, atr, tr, close_pos, vwap, ema9, ema21)

    def release_signal(self, candle: dict, result: SignalGradeResult):
        """Release the in-memory signal lock after a retryable persistence failure."""
        symbol = str(candle.get("symbol") or "")
        exchange = str(candle.get("exchange") or "")
        key = f"{symbol}|{exchange}"
        ts = candle.get("timestamp")
        if self._last_signal_ts.get(key) != ts: return
        self._last_signal_candle.pop((key,str(result.signal_type).upper(),str(result.grade)),None)
        self._last_signal_bar.pop(key,None)
        self._last_signal_ts.pop(key,None)
    def update_prev_values(self, symbol: str, adx: float, plus_di: float,
                           minus_di: float, atr: float, rvol: float):
        """Compatibility API: ADX state is advanced during each candle evaluation."""
        if symbol:
            self._last_adx.setdefault(symbol, float(adx))
