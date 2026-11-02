"""
src/producer/scenarios.py
──────────────────────────
Scenario injection for the shaper: festive surges, SKU spikes, write-off
bursts, and supply disruptions.

Scenario labels are written ONLY to data/truth/scenario_labels.jsonl —
never into events or features (AGENTS.md §5.5.5 step 10, §11).

Public API
──────────
  ScenarioEngine(config_path, params, rng)
  engine.is_active(scenario_type, sim_time) -> bool
  engine.rate_multiplier(sim_time) -> float   # for pacing
  engine.lead_time_multiplier(warehouse_id, sim_time) -> float
  engine.active_pool(sim_time) -> str         # "retail"|"festive"|"bulk"
  engine.write_labels(output_dir) -> Path
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import yaml


# ──────────────────────────────────────────────────────────────────────────────
# Scenario instance
# ──────────────────────────────────────────────────────────────────────────────

@dataclass
class ScenarioInstance:
    kind:        str               # "festive"|"sku-spike"|"writeoff-burst"|"supply-disruption"
    start_s:     float             # seconds since run start (wall or virtual)
    duration_s:  float
    target:      dict[str, str]   = field(default_factory=dict)  # optional {warehouse_id, sku}
    instance_id: str               = field(default_factory=lambda: str(uuid.uuid4()))

    @property
    def end_s(self) -> float:
        return self.start_s + self.duration_s


# ──────────────────────────────────────────────────────────────────────────────
# ScenarioEngine
# ──────────────────────────────────────────────────────────────────────────────

class ScenarioEngine:
    """
    Manages active scenarios and tracks labels.

    Parameters
    ----------
    config_path:
        Path to a scenario YAML file (e.g. config/scenarios/demo.yaml).
    params:
        Loaded params.json dict (for FESTIVE_RATE_MULT, SPIKE_MULT, etc.).
    rng:
        Seeded numpy RNG (for choosing random targets when not specified).
    run_start:
        Wall-clock or virtual-clock datetime when the run began.
    hub_list:
        List of warehouse_id strings to choose targets from.
    sku_list:
        List of sku strings to choose targets from.
    """

    def __init__(
        self,
        config_path: str | Path,
        params: dict[str, Any],
        rng: np.random.Generator,
        run_start: datetime,
        hub_list: list[str],
        sku_list: list[str],
    ) -> None:
        self._params = params
        self._rng = rng
        self._run_start = run_start
        self._hubs = hub_list
        self._skus = sku_list
        self._instances: list[ScenarioInstance] = []
        self._labels: list[dict[str, Any]] = []

        self._festive_mult: float = float(params.get("festive_rate_mult", 5.0))
        self._spike_mult:   float = float(params.get("spike_mult", 8.0))
        self._disruption_mult: float = float(params.get("disruption_lead_mult", 3.0))
        self._festive_cities: list[str] = params.get("festive_cities", [])

        self._load(config_path)

    def _elapsed_s(self, sim_time: datetime) -> float:
        """Seconds since run_start (works for both wall and virtual clock)."""
        return (sim_time - self._run_start).total_seconds()

    def _random_hub(self) -> str:
        return self._hubs[int(self._rng.integers(0, len(self._hubs)))]

    def _random_sku(self) -> str:
        return self._skus[int(self._rng.integers(0, len(self._skus)))]

    def _load(self, config_path: str | Path) -> None:
        with open(config_path, "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f)

        for raw in cfg.get("instances", []):
            target = raw.get("target", {})
            if not target.get("warehouse_id") and self._hubs:
                target["warehouse_id"] = self._random_hub()
            if not target.get("sku") and self._skus:
                target["sku"] = self._random_sku()

            inst = ScenarioInstance(
                kind=raw["type"],
                start_s=float(raw["start_s"]),
                duration_s=float(raw["duration_s"]),
                target=target,
            )
            self._instances.append(inst)

    def _active(self, sim_time: datetime) -> list[ScenarioInstance]:
        elapsed = self._elapsed_s(sim_time)
        return [i for i in self._instances if i.start_s <= elapsed < i.end_s]

    # ── Public API ────────────────────────────────────────────────────────────

    def is_active(self, kind: str, sim_time: datetime) -> bool:
        """True if any instance of the given kind is active at sim_time."""
        return any(i.kind == kind for i in self._active(sim_time))

    def rate_multiplier(self, sim_time: datetime) -> float:
        """
        Overall rate multiplier from active scenarios.
        festive → FESTIVE_RATE_MULT; sku-spike → SPIKE_MULT on one key only.
        """
        mult = 1.0
        for inst in self._active(sim_time):
            if inst.kind == "festive":
                mult = max(mult, self._festive_mult)
        return mult

    def spike_keys(self, sim_time: datetime) -> list[tuple[str, str]]:
        """Return (warehouse_id, sku) pairs being spiked right now."""
        keys = []
        for inst in self._active(sim_time):
            if inst.kind == "sku-spike":
                wh  = inst.target.get("warehouse_id", "")
                sku = inst.target.get("sku", "")
                if wh and sku:
                    keys.append((wh, sku))
        return keys

    def spike_multiplier(self, warehouse_id: str, sku: str, sim_time: datetime) -> float:
        """Demand multiplier for this key from any active sku-spike."""
        for inst in self._active(sim_time):
            if inst.kind == "sku-spike":
                if (inst.target.get("warehouse_id") == warehouse_id
                        and inst.target.get("sku") == sku):
                    return self._spike_mult
        return 1.0

    def lead_time_multiplier(self, warehouse_id: str, sim_time: datetime) -> float:
        """Lead time multiplier for this hub from any active supply-disruption."""
        for inst in self._active(sim_time):
            if inst.kind == "supply-disruption":
                if (not inst.target.get("warehouse_id")
                        or inst.target.get("warehouse_id") == warehouse_id):
                    return self._disruption_mult
        return 1.0

    def active_pool(self, sim_time: datetime) -> str:
        """Return which pool to draw from: 'festive', 'bulk', or 'retail'."""
        if self.is_active("festive", sim_time):
            return "festive"
        return "retail"

    def writeoff_burst_active(self, warehouse_id: str, sku: str, sim_time: datetime) -> bool:
        """True if a writeoff-burst is active for this key."""
        for inst in self._active(sim_time):
            if inst.kind == "writeoff-burst":
                if (inst.target.get("warehouse_id") == warehouse_id
                        and inst.target.get("sku") == sku):
                    return True
        return False

    def record_label(self, sim_time: datetime) -> None:
        """
        Record labels for all currently active scenarios at this sim_time.
        Called periodically by the shaper. Labels go to data/truth/ only.
        """
        for inst in self._active(sim_time):
            self._labels.append({
                "instance_id": inst.instance_id,
                "type": inst.kind,
                "sim_time": sim_time.isoformat(),
                "target": inst.target,
            })

    def write_labels(self, output_dir: str | Path) -> Path:
        """
        Write all accumulated labels to data/truth/scenario_labels.jsonl.
        Returns the path written.
        """
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        out_path = output_dir / "scenario_labels.jsonl"
        with out_path.open("w", encoding="utf-8") as f:
            for label in self._labels:
                f.write(json.dumps(label) + "\n")
        return out_path
