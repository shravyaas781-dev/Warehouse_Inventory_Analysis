"""
src/common/simtime.py
──────────────────────
Simulated-time helpers shared by the shaper, processor and ML scorer.

One simulated day = SIM_DAY_SECONDS real seconds (env var, default 60).

  sim_day(event_time)   -> int   # monotonically increasing simulated day index
  sim_weekday(event_time) -> int  # 0=Mon … 6=Sun (7-day cycle)

Both functions are pure (no side-effects, no I/O) so they are unit-testable
without Kafka or a database.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Configuration: read SIM_DAY_SECONDS from the environment.
# Import settings lazily to avoid circular imports in unit tests.
# ---------------------------------------------------------------------------

def _sim_day_seconds() -> int:
    """Return SIM_DAY_SECONDS from the environment (default 60)."""
    try:
        from config.settings import settings  # type: ignore[import]
        return settings.sim_day_seconds
    except Exception:
        return int(os.environ.get("SIM_DAY_SECONDS", "60"))


# ---------------------------------------------------------------------------
# Epoch reference — all simulated days are counted from Unix epoch (1970-01-01)
# so that `sim_weekday` produces a stable weekday for any absolute timestamp.
# ---------------------------------------------------------------------------

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def sim_day(event_time: datetime) -> int:
    """
    Return the simulated day index for the given event time.

    sim_day = floor(seconds_since_epoch / SIM_DAY_SECONDS)

    Parameters
    ----------
    event_time:
        A timezone-aware datetime (UTC preferred).  If naive, treated as UTC.

    Returns
    -------
    int  -- monotonically increasing simulated day index (0-based from epoch).
    """
    if event_time.tzinfo is None:
        event_time = event_time.replace(tzinfo=timezone.utc)
    elapsed = (event_time - _EPOCH).total_seconds()
    sds = _sim_day_seconds()
    return int(elapsed // sds)


def sim_weekday(event_time: datetime) -> int:
    """
    Return the simulated weekday in [0, 6], where 0 = Monday.

    sim_weekday = sim_day(event_time) % 7

    Parameters
    ----------
    event_time:
        A timezone-aware datetime (UTC preferred).  If naive, treated as UTC.

    Returns
    -------
    int -- 0 (Monday) through 6 (Sunday).
    """
    return sim_day(event_time) % 7
