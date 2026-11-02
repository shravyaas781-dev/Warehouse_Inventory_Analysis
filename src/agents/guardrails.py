"""
src/agents/guardrails.py
─────────────────────────
Deterministic guardrail engine enforced before and after the Critic.
The LLM cannot override these rules.

AGENTS.md §6.3 "Guardrails"
"""
from __future__ import annotations

import yaml
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.common.logging_setup import get_logger

log = get_logger(__name__)

_DEFAULT_CONFIG = Path("config/agents.yaml")


@dataclass
class GuardrailResult:
    allowed:   bool
    reason:    str = ""
    violation: str = ""


class GuardrailEngine:
    """
    Enforces policy constraints on proposed actions.
    All checks are deterministic Python — no LLM involvement.
    """

    def __init__(self, config_path: str | Path = _DEFAULT_CONFIG) -> None:
        with open(config_path, "r") as f:
            cfg = yaml.safe_load(f)
        g = cfg.get("guardrails", {})
        self._max_order_units_mult: float = float(g.get("max_order_units_multiplier", 3.0))
        self._auto_approve_limit:   float = float(g.get("auto_approve_limit_inr", 50_000))
        self._budget_per_day:       float = float(g.get("budget_inr_per_day", 500_000))
        self._cooldown_days:        int   = int(g.get("cooldown_sim_days", 2))
        self._min_confidence:       float = float(g.get("min_confidence", 0.6))
        self._cost_ratio:           float = float(g.get("cost_ratio", 0.7))
        self._transfer_safety:      bool  = bool(g.get("transfer_safety", True))
        self._enabled:              bool  = bool(g.get("enabled", True))
        self._dry_run:              bool  = bool(g.get("dry_run", False))

        self._cooldown_tracker: dict[tuple[str, str], float] = {}
        self._daily_spend:      float = 0.0

    def check_proposal(
        self,
        action_type:     str,           # "REPLENISH_ORDER" | "TRANSFER_REQUEST"
        warehouse_id:    str,
        sku:             str,
        quantity:        int,
        selling_price:   float,
        order_up_to:     float,         # expected replenishment ceiling
        confidence:      float,
        current_sim_day: float,
        source_stock:    int = 0,       # for TRANSFER: source hub current stock
        source_rop:      float = 0.0,   # for TRANSFER: source hub reorder point
    ) -> GuardrailResult:
        if not self._enabled:
            return GuardrailResult(False, "Agents disabled", "AGENTS_DISABLED")

        if confidence < self._min_confidence:
            return GuardrailResult(
                False,
                f"Confidence {confidence:.2f} < {self._min_confidence}",
                "LOW_CONFIDENCE",
            )

        max_units = max(1, int(self._max_order_units_mult * order_up_to))
        if quantity > max_units:
            return GuardrailResult(
                False,
                f"quantity {quantity} > max {max_units} (3× order-up-to)",
                "EXCEEDS_MAX_UNITS",
            )

        cost_inr = quantity * selling_price * self._cost_ratio
        if self._daily_spend + cost_inr > self._budget_per_day:
            return GuardrailResult(
                False,
                f"Daily budget {self._budget_per_day} INR would be exceeded",
                "BUDGET_EXCEEDED",
            )

        key = (warehouse_id, sku)
        last_action_day = self._cooldown_tracker.get(key, -999.0)
        if current_sim_day - last_action_day < self._cooldown_days:
            return GuardrailResult(
                False,
                f"Cooldown: last action at sim_day {last_action_day:.0f}",
                "COOLDOWN_ACTIVE",
            )

        if action_type == "TRANSFER_REQUEST" and self._transfer_safety:
            if source_stock - quantity < source_rop:
                return GuardrailResult(
                    False,
                    "Transfer would push source hub below its reorder point",
                    "SOURCE_BELOW_ROP",
                )

        return GuardrailResult(True, "ok")

    def record_action(self, warehouse_id: str, sku: str, cost_inr: float, sim_day: float) -> None:
        """Call after a proposal is executed to update spend and cooldown."""
        self._daily_spend += cost_inr
        self._cooldown_tracker[(warehouse_id, sku)] = sim_day

    def needs_human_approval(self, quantity: int, selling_price: float) -> bool:
        """True if the proposal cost exceeds AUTO_APPROVE_LIMIT_INR."""
        cost = quantity * selling_price * self._cost_ratio
        return cost > self._auto_approve_limit

    def is_dry_run(self) -> bool:
        return self._dry_run

    def reset_daily_budget(self) -> None:
        self._daily_spend = 0.0
