"""
src/processor/features.py
──────────────────────────
Builds the FeatureMessage published to `inventory-features` when a tumbling
window closes for a (warehouse_id, sku) key.

This module is called from processor/main.py but has no Kafka or DB
dependencies — it is a pure transformation that is unit-testable.

AGENTS.md §6.2
"""
from __future__ import annotations

from datetime import datetime

from src.common.models import FeatureMessage
from src.common.simtime import sim_weekday


def build_feature_message(
    window_start:         datetime,
    window_end:           datetime,
    warehouse_id:         str,
    sku:                  str,
    inbound_units:        int,
    outbound_units:       int,
    return_units:         int,
    writeoff_units:       int,
    event_count:          int,
    stock_end:            int,
    ema_demand:           float,
    days_of_cover:        float,
    sliding_avg_outbound: float,
    lag_history:          list[int],  # recent closed windows, newest first (any length)
    lag_depth:            int = 6,    # how many lags to include
) -> FeatureMessage:
    """
    Build a FeatureMessage from the aggregated state of a closed tumbling window.

    Parameters
    ----------
    lag_history:
        List of outbound_units from recently closed windows, newest first.
        Must be provided with at least `lag_depth` elements if the key is
        past the WARMUP_WINDOWS period; older windows can pad with 0.
    lag_depth:
        Number of lag values to include. AGENTS.md default: 6.

    Returns
    -------
    FeatureMessage ready to serialize and publish.
    """
    lags = list(lag_history[:lag_depth])
    # Pad with zeros if fewer windows than lag_depth have been seen
    while len(lags) < lag_depth:
        lags.append(0)

    return FeatureMessage(
        window_start=window_start,
        window_end=window_end,
        warehouse_id=warehouse_id,
        sku=sku,
        outbound_units=outbound_units,
        inbound_units=inbound_units,
        return_units=return_units,
        writeoff_units=writeoff_units,
        event_count=event_count,
        stock_end=stock_end,
        ema_demand=round(ema_demand, 4),
        days_of_cover=round(days_of_cover, 4),
        sliding_avg_outbound=round(sliding_avg_outbound, 4),
        lags_outbound=lags,
        sim_weekday=sim_weekday(window_end),
    )
