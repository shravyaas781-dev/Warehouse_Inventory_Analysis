"""
src/producer/stock_model.py
────────────────────────────
Simulated stock per (warehouse_id, sku) key.

Keeps in-memory running stock updated by every event. Pure state class —
no Kafka or DB calls. Used by the shaper for replenishment decisions.

AGENTS.md §5.5.5 rules 6-8.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Optional

from src.common.models import EventType, InventoryEvent, TransferDirection


@dataclass
class StockModel:
    """
    In-memory stock tracker for the shaper simulation.

    Not checkpointed — every new shaper run starts fresh (make reset).
    """
    _stock: dict[tuple[str, str], int] = field(
        default_factory=lambda: defaultdict(int)
    )
    # Tracks whether an open replenishment order exists for a key
    _open_orders: dict[tuple[str, str], bool] = field(
        default_factory=lambda: defaultdict(bool)
    )

    # ── Helpers ──────────────────────────────────────────────────────────────

    def key(self, warehouse_id: str, sku: str) -> tuple[str, str]:
        return (warehouse_id, sku)

    def get(self, warehouse_id: str, sku: str) -> int:
        """Return current simulated stock (may be negative if oversold)."""
        return self._stock[self.key(warehouse_id, sku)]

    def set(self, warehouse_id: str, sku: str, qty: int) -> None:
        """Directly set stock (used for opening adjustments)."""
        self._stock[self.key(warehouse_id, sku)] = qty

    def apply(self, event: InventoryEvent) -> int:
        """Apply a stock event and return the new stock level."""
        k = self.key(event.warehouse_id, event.sku)
        self._stock[k] += event.stock_delta
        return self._stock[k]

    def has_open_order(self, warehouse_id: str, sku: str) -> bool:
        return self._open_orders[self.key(warehouse_id, sku)]

    def mark_order_open(self, warehouse_id: str, sku: str) -> None:
        self._open_orders[self.key(warehouse_id, sku)] = True

    def mark_order_closed(self, warehouse_id: str, sku: str) -> None:
        self._open_orders[self.key(warehouse_id, sku)] = False

    def all_keys(self) -> list[tuple[str, str]]:
        return list(self._stock.keys())

    def snapshot(self) -> dict[tuple[str, str], int]:
        """Return a copy of the current stock dict."""
        return dict(self._stock)
