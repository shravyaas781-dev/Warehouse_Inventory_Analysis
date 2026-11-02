"""
src/producer/derived_events.py
───────────────────────────────
Stateful derived events: returns, write-offs, and bulk basket expansion.

All functions here schedule or generate events that the shaper emits in
addition to the primary OUTBOUND demand event. They depend on the current
simulated clock and stock model but make no Kafka or DB calls.

AGENTS.md §5.5.5 steps 8 (returns), 9 (write-offs), 2 (basket expansion).
"""
from __future__ import annotations

import uuid
import zlib
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np

from src.common.models import EventSource, EventType, InventoryEvent, TransferDirection


# ──────────────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────────────

def _zone(sku: str) -> str:
    """Default zone: Z{crc32(sku) % 8} using zlib.crc32 (stable, not salted)."""
    return f"Z{zlib.crc32(sku.encode()) & 0xFFFFFFFF % 8}"


def _sample_quantile(table: list[list[float]], rng: np.random.Generator) -> int:
    """Draw from a cumulative-probability/value quantile table."""
    u = rng.random()
    for cum_prob, val in table:
        if u <= cum_prob:
            return max(1, int(val))
    return max(1, int(table[-1][1]))


# ──────────────────────────────────────────────────────────────────────────────
# Returns  (AGENTS.md §5.5.5 step 8)
# ──────────────────────────────────────────────────────────────────────────────

class ReturnScheduler:
    """
    Schedules future INBOUND (zone=RETURNS) events for each OUTBOUND.

    Pending returns are held in a list and must be flushed by the shaper loop.
    """

    def __init__(
        self,
        return_rate: float,
        return_qty_table: list[list[float]],
        return_delay_days: tuple[int, int],
        sim_day_seconds: int,
        rng: np.random.Generator,
    ) -> None:
        self._rate = return_rate
        self._qty_table = return_qty_table
        self._delay_min, self._delay_max = return_delay_days
        self._sds = sim_day_seconds
        self._rng = rng
        self._pending: list[InventoryEvent] = []

    def schedule(
        self,
        source_event: InventoryEvent,
        run_id: str,
        seq: list[int],
    ) -> None:
        """
        Possibly schedule a return for the given OUTBOUND event.
        Appends to internal pending list; call flush() to retrieve due returns.
        """
        if self._rng.random() >= self._rate:
            return
        qty = min(source_event.quantity, _sample_quantile(self._qty_table, self._rng))
        if qty <= 0:
            return
        delay_days = int(self._rng.integers(self._delay_min, self._delay_max + 1))
        return_time = source_event.event_time + timedelta(seconds=delay_days * self._sds)
        seq[0] += 1
        ev = InventoryEvent(
            event_id=str(uuid.uuid5(uuid.UUID(run_id), f"ret-{seq[0]}")),
            event_time=return_time,
            warehouse_id=source_event.warehouse_id,
            city=source_event.city,
            channel=source_event.channel,
            sku=source_event.sku,
            event_type=EventType.INBOUND,
            quantity=qty,
            zone="RETURNS",
            source=EventSource.SHAPER,
        )
        self._pending.append(ev)

    def flush_due(self, current_time: datetime) -> list[InventoryEvent]:
        """Return and remove all pending returns whose event_time <= current_time."""
        due = [e for e in self._pending if e.event_time <= current_time]
        self._pending = [e for e in self._pending if e.event_time > current_time]
        return sorted(due, key=lambda e: e.event_time)

    def all_pending(self) -> list[InventoryEvent]:
        """Return all pending returns (for end-of-run flush)."""
        return sorted(self._pending, key=lambda e: e.event_time)

    def clear(self) -> None:
        self._pending.clear()


# ──────────────────────────────────────────────────────────────────────────────
# Write-offs  (AGENTS.md §5.5.5 step 9)
# ──────────────────────────────────────────────────────────────────────────────

def maybe_emit_writeoffs(
    source_event: InventoryEvent,
    current_stock: int,
    damage_rate: float,
    adjustment_rate: float,
    writeoff_scale: float,
    damage_qty_table: list[list[float]],
    adjustment_qty_table: list[list[float]],
    writeoff_max_fraction: float,
    rng: np.random.Generator,
    run_id: str,
    seq: list[int],
) -> list[InventoryEvent]:
    """
    Possibly emit DAMAGE and/or negative ADJUSTMENT write-off events.

    Both rates are multiplied by writeoff_scale (use > 1 to make them visible).
    Quantity is capped at writeoff_max_fraction of current stock (at least 1).
    """
    events: list[InventoryEvent] = []
    max_qty = max(1, int(current_stock * writeoff_max_fraction))

    for kind, rate, table in [
        (EventType.DAMAGE,     damage_rate * writeoff_scale,     damage_qty_table),
        (EventType.ADJUSTMENT, adjustment_rate * writeoff_scale, adjustment_qty_table),
    ]:
        if rng.random() >= rate:
            continue
        raw_qty = _sample_quantile(table, rng)
        qty = min(raw_qty, max_qty)
        if qty <= 0:
            continue
        # DAMAGE is positive quantity (stock -qty); ADJUSTMENT is negative
        emit_qty = qty if kind == EventType.DAMAGE else -qty
        seq[0] += 1
        ev = InventoryEvent(
            event_id=str(uuid.uuid5(uuid.UUID(run_id), f"wo-{seq[0]}")),
            event_time=source_event.event_time,
            warehouse_id=source_event.warehouse_id,
            city=None,
            channel=None,
            sku=source_event.sku,
            event_type=kind,
            quantity=emit_qty,
            zone=_zone(source_event.sku),
            source=EventSource.SHAPER,
        )
        events.append(ev)
    return events


# ──────────────────────────────────────────────────────────────────────────────
# Bulk basket expansion  (AGENTS.md §5.5.5 step 2)
# ──────────────────────────────────────────────────────────────────────────────

def expand_bulk_basket(
    first_tuple: Any,  # GenTuple from pools.py
    pool_iter: Any,    # iterator over GenTuple
    basket_size_table: list[list[float]],
    basket_max: int,
    warehouse_id: str,
    event_time: datetime,
    run_id: str,
    seq: list[int],
    rng: np.random.Generator,
) -> list[InventoryEvent]:
    """
    Expand one bulk order into a basket of k lines sharing city, channel,
    and event_time.

    k is drawn from basket_size_table, capped at basket_max.
    The first line uses first_tuple; additional lines take sku + quantity
    from pool_iter (independent draws).

    Returns a list of OUTBOUND InventoryEvent objects.
    """
    k = min(_sample_quantile(basket_size_table, rng), basket_max)
    events: list[InventoryEvent] = []
    tuples = [first_tuple] + [next(pool_iter) for _ in range(k - 1)]

    for t in tuples:
        seq[0] += 1
        ev = InventoryEvent(
            event_id=str(uuid.uuid5(uuid.UUID(run_id), f"bulk-{seq[0]}")),
            event_time=event_time,
            warehouse_id=warehouse_id,
            city=first_tuple.city,        # shared city
            channel=first_tuple.channel,  # shared channel
            sku=t.sku,
            event_type=EventType.OUTBOUND,
            quantity=t.quantity,
            zone=_zone(t.sku),
            source=EventSource.DATAGEN,
        )
        events.append(ev)
    return events
