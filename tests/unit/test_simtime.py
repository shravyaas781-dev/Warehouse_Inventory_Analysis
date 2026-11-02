"""
tests/unit/test_simtime.py
───────────────────────────
Unit tests for src/common/simtime.py — no Kafka, no DB.
"""
from datetime import datetime, timezone

import pytest

from src.common.simtime import sim_day, sim_weekday


def _utc(year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc)


class TestSimDay:
    def test_epoch_is_day_zero(self):
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        # At 60s/day: day 0 for the first 60 seconds
        assert sim_day(epoch) == 0

    def test_advances_after_one_day(self, monkeypatch):
        """Patch SIM_DAY_SECONDS = 60, then after 60s elapsed we should be at day 1."""
        import os
        monkeypatch.setenv("SIM_DAY_SECONDS", "60")
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        from datetime import timedelta
        t1 = epoch + timedelta(seconds=60)
        assert sim_day(t1) == 1

    def test_naive_datetime_treated_as_utc(self):
        naive = datetime(1970, 1, 1, 0, 0, 0)  # no tzinfo
        aware = datetime(1970, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
        assert sim_day(naive) == sim_day(aware)

    def test_monotonically_increasing(self, monkeypatch):
        monkeypatch.setenv("SIM_DAY_SECONDS", "60")
        from datetime import timedelta
        base = datetime(1970, 1, 1, tzinfo=timezone.utc)
        days = [sim_day(base + timedelta(seconds=i * 60)) for i in range(10)]
        assert days == list(range(10))


class TestSimWeekday:
    def test_returns_value_0_to_6(self, monkeypatch):
        monkeypatch.setenv("SIM_DAY_SECONDS", "60")
        from datetime import timedelta
        base = datetime(1970, 1, 1, tzinfo=timezone.utc)
        for i in range(14):
            wd = sim_weekday(base + timedelta(seconds=i * 60))
            assert 0 <= wd <= 6

    def test_7_day_cycle(self, monkeypatch):
        monkeypatch.setenv("SIM_DAY_SECONDS", "60")
        from datetime import timedelta
        base = datetime(1970, 1, 1, tzinfo=timezone.utc)
        wd_start = sim_weekday(base)
        wd_plus7 = sim_weekday(base + timedelta(seconds=7 * 60))
        assert wd_start == wd_plus7
