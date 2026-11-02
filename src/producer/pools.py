"""
src/producer/pools.py
──────────────────────
In-process tuple pools for --source local mode.

When Kafka Connect / Java 17 is unavailable, the shaper uses these pools
to sample (sku, city, channel, quantity) tuples in-process from params.json
instead of consuming from gen-* topics.

AGENTS.md §5.5.4 "Fallback"

Public API
──────────
  RetailPool(params, rng)   – samples from retail_pool
  BulkPool(params, rng)     – samples from bulk_pool using bulk_quantity_table
  FestivePool(params, rng)  – retail pool restricted to festive cities
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator

import numpy as np


# ──────────────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────────────

def _load_params(params_path: str | Path | None = None) -> dict[str, Any]:
    if params_path is None:
        params_path = Path(__file__).resolve().parents[2] / "config" / "params.json"
    with open(params_path, "r", encoding="utf-8") as f:
        return json.load(f)


def _sample_quantile(table: list[list[float]], rng: np.random.Generator) -> int:
    """
    Draw a sample from a (probability, value) quantile table.
    table: list of [cumulative_prob, value] pairs sorted ascending by prob.
    """
    u = rng.random()
    for cum_prob, val in table:
        if u <= cum_prob:
            return max(1, int(val))
    return max(1, int(table[-1][1]))


# ──────────────────────────────────────────────────────────────────────────────
# Tuple dataclass
# ──────────────────────────────────────────────────────────────────────────────

@dataclass
class GenTuple:
    """A single (sku, city, channel, quantity) tuple as Datagen would emit."""
    sku:      str
    city:     str
    channel:  str
    quantity: int


# ──────────────────────────────────────────────────────────────────────────────
# RetailPool
# ──────────────────────────────────────────────────────────────────────────────

class RetailPool:
    """
    Samples retail tuples (sku, city, channel, quantity) from params.json.

    Mirrors the bootstrap resample of the India Retail Sales dataset:
    (city, channel, quantity) is drawn jointly from real rows;
    sku is drawn independently by sku_weights.

    AGENTS.md §5.5.2 — retail_pool parameter.
    """

    def __init__(
        self,
        params: dict[str, Any] | None = None,
        rng: np.random.Generator | None = None,
        params_path: str | Path | None = None,
    ) -> None:
        if params is None:
            params = _load_params(params_path)
        self._pool: list[dict[str, Any]] = params["retail_pool"]
        self._n = len(self._pool)
        self._rng = rng or np.random.default_rng(42)

    def sample(self) -> GenTuple:
        idx = int(self._rng.integers(0, self._n))
        row = self._pool[idx]
        return GenTuple(
            sku=row["sku"],
            city=row["city"],
            channel=row["channel"],
            quantity=int(row["quantity"]),
        )

    def __iter__(self) -> Iterator[GenTuple]:
        while True:
            yield self.sample()


# ──────────────────────────────────────────────────────────────────────────────
# BulkPool
# ──────────────────────────────────────────────────────────────────────────────

class BulkPool:
    """
    Samples bulk-wholesale tuples from params.json.

    Quantity drawn from bulk_quantity_table; sku, city and channel drawn
    independently from bulk_pool rows.

    AGENTS.md §5.5.2 — bulk_pool + bulk_quantity_table parameters.
    """

    def __init__(
        self,
        params: dict[str, Any] | None = None,
        rng: np.random.Generator | None = None,
        params_path: str | Path | None = None,
    ) -> None:
        if params is None:
            params = _load_params(params_path)
        self._pool: list[dict[str, Any]] = params["bulk_pool"]
        self._qty_table: list[list[float]] = params["bulk_quantity_table"]
        self._n = len(self._pool)
        self._rng = rng or np.random.default_rng(42)

    def sample(self) -> GenTuple:
        idx = int(self._rng.integers(0, self._n))
        row = self._pool[idx]
        qty = _sample_quantile(self._qty_table, self._rng)
        return GenTuple(
            sku=row["sku"],
            city=row["city"],
            channel=row["channel"],
            quantity=qty,
        )

    def __iter__(self) -> Iterator[GenTuple]:
        while True:
            yield self.sample()


# ──────────────────────────────────────────────────────────────────────────────
# FestivePool
# ──────────────────────────────────────────────────────────────────────────────

class FestivePool:
    """
    Samples festive-scenario tuples — retail pool restricted to festive cities.

    AGENTS.md §5.5.2 — festive_cities + retail_pool parameters.
    """

    def __init__(
        self,
        params: dict[str, Any] | None = None,
        rng: np.random.Generator | None = None,
        params_path: str | Path | None = None,
    ) -> None:
        if params is None:
            params = _load_params(params_path)
        festive_cities: list[str] = params.get("festive_cities", [])
        full_pool: list[dict[str, Any]] = params["retail_pool"]
        if festive_cities:
            self._pool = [r for r in full_pool if r["city"] in festive_cities] or full_pool
        else:
            self._pool = full_pool
        self._n = len(self._pool)
        self._rng = rng or np.random.default_rng(42)

    def sample(self) -> GenTuple:
        idx = int(self._rng.integers(0, self._n))
        row = self._pool[idx]
        return GenTuple(
            sku=row["sku"],
            city=row["city"],
            channel=row["channel"],
            quantity=int(row["quantity"]),
        )

    def __iter__(self) -> Iterator[GenTuple]:
        while True:
            yield self.sample()
