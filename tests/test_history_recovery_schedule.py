"""Scheduling tests for late-startup Angel One history recovery."""
from datetime import datetime
from zoneinfo import ZoneInfo

from market_data.angelone_adapter import AngelOneAdapter

IST = ZoneInfo("Asia/Kolkata")


def local_time(value):
    return datetime.fromisoformat(value).replace(tzinfo=IST)


def test_history_recovery_is_allowed_during_market_hours_after_premarket():
    assert AngelOneAdapter._is_history_window_open(local_time("2026-12-18T13:15:00"))


def test_history_recovery_is_allowed_after_market_close_on_weekdays():
    assert AngelOneAdapter._is_history_window_open(local_time("2026-12-18T18:06:00"))


def test_history_recovery_waits_for_weekday_after_weekend():
    assert not AngelOneAdapter._is_history_window_open(local_time("2026-12-19T10:00:00"))
    assert AngelOneAdapter._next_history_window_start(
        local_time("2026-12-19T10:00:00")
    ) == local_time("2026-12-21T08:00:00")


def test_rate_limit_retry_uses_same_day_cooldown_when_possible():
    assert AngelOneAdapter._next_history_retry_at(
        local_time("2026-12-18T18:06:00"), delay_minutes=15
    ) == local_time("2026-12-18T18:21:00")


def test_rate_limit_retry_does_not_cross_into_closed_weekend_window():
    assert AngelOneAdapter._next_history_retry_at(
        local_time("2026-12-18T23:50:00"), delay_minutes=15
    ) == local_time("2026-12-21T08:00:00")
