"""Relative Volume (RVOL) utility with prior-bar-only baseline semantics."""
from collections import defaultdict, deque
from datetime import datetime
from typing import Deque, Dict, Optional

import numpy as np


class RelativeVolumeCalculator:
    """RVOL against previous samples for the same symbol/time bucket."""

    def __init__(self, window_size: int = 20, time_bucket_minutes: int = 30,
                 minimum_samples: int = 5):
        self.window_size = max(2, int(window_size))
        self.time_bucket_minutes = max(1, int(time_bucket_minutes))
        self.minimum_samples = max(2, int(minimum_samples))
        self.symbol_histories: Dict[str, Deque[float]] = defaultdict(
            lambda: deque(maxlen=self.window_size)
        )
        self.bucket_histories: Dict[str, Deque[float]] = defaultdict(
            lambda: deque(maxlen=self.window_size)
        )
        self._last_bucket_key: Optional[str] = None

    def _get_bucket_key(self, timestamp: datetime) -> str:
        local_time = timestamp.timetz() if timestamp.tzinfo else timestamp.time()
        bucket_minute = (local_time.minute // self.time_bucket_minutes) * self.time_bucket_minutes
        return f"{local_time.hour:02d}{bucket_minute:02d}"

    def _key(self, symbol: str, timestamp: datetime) -> str:
        return f"{str(symbol).upper()}|{self._get_bucket_key(timestamp)}"

    def add_volume(self, timestamp: datetime, volume: float, symbol: str = "GLOBAL"):
        try:
            value = float(volume)
        except (TypeError, ValueError, OverflowError):
            return
        if not np.isfinite(value) or value <= 0:
            return
        key = self._key(symbol, timestamp)
        self.bucket_histories[key].append(value)
        self.symbol_histories[str(symbol).upper()].append(value)
        self._last_bucket_key = key

    def get_rvol(self, timestamp: datetime, current_volume: float,
                 symbol: str = "GLOBAL") -> Optional[float]:
        try:
            current = float(current_volume)
        except (TypeError, ValueError, OverflowError):
            return None
        if not np.isfinite(current) or current <= 0:
            return None

        bucket_history = self.bucket_histories.get(self._key(symbol, timestamp))
        if bucket_history is not None and len(bucket_history) >= self.minimum_samples:
            baseline = list(bucket_history)
        else:
            symbol_history = self.symbol_histories.get(str(symbol).upper())
            if symbol_history is None or len(symbol_history) < self.minimum_samples:
                return None
            baseline = list(symbol_history)

        average = float(np.mean(baseline))
        if not np.isfinite(average) or average <= 0:
            return None
        return round(current / average, 4)

    def get_rvol_from_buckets(self, bucket_key: str, current_volume: float,
                              symbol: str = "GLOBAL") -> Optional[float]:
        history = self.bucket_histories.get(f"{str(symbol).upper()}|{bucket_key}")
        if history is None or len(history) < self.minimum_samples:
            return None
        try:
            current = float(current_volume)
        except (TypeError, ValueError, OverflowError):
            return None
        average = float(np.mean(list(history)))
        if not np.isfinite(current) or current <= 0 or not np.isfinite(average) or average <= 0:
            return None
        return round(current / average, 4)

    def get_statistics(self) -> dict:
        return {
            "total_volume_entries": sum(len(values) for values in self.symbol_histories.values()),
            "active_time_buckets": len(self.bucket_histories),
            "last_bucket_key": self._last_bucket_key,
            "window_size": self.window_size,
            "minimum_samples": self.minimum_samples,
        }


_rvol_calculator: Optional[RelativeVolumeCalculator] = None


def get_rvol_calculator() -> RelativeVolumeCalculator:
    global _rvol_calculator
    if _rvol_calculator is None:
        _rvol_calculator = RelativeVolumeCalculator(window_size=20, time_bucket_minutes=30)
    return _rvol_calculator


def calculate_rvol(calculator: RelativeVolumeCalculator, timestamp: datetime,
                   current_volume: float, symbol: str = "GLOBAL") -> Optional[float]:
    """Compute against existing samples, then append the closed-bar volume."""
    value = calculator.get_rvol(timestamp, current_volume, symbol=symbol)
    calculator.add_volume(timestamp, current_volume, symbol=symbol)
    return value
