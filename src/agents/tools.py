"""
src/agents/tools.py
────────────────────
Typed read/compute/guarded-write tools exposed to the LLM as JSON schemas.

The LLM proposes tool calls; Python executes them and validates arguments.
No arithmetic happens in the LLM — only in these functions.

AGENTS.md §6.3 "Tools"
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import psycopg
from pydantic import BaseModel, Field

from config.settings import settings as _settings
from src.common.logging_setup import get_logger

log = get_logger(__name__)


# ──────────────────────────────────────────────────────────────────────────────
# Tool argument schemas (Pydantic for validation)
# ──────────────────────────────────────────────────────────────────────────────

class GetStockArgs(BaseModel):
    warehouse_id: str
    sku:          str

class GetWindowHistoryArgs(BaseModel):
    warehouse_id: str
    sku:          str
    n_windows:    int = Field(default=6, ge=1, le=30)

class GetForecastArgs(BaseModel):
    warehouse_id: str
    sku:          str

class GetStockoutRiskArgs(BaseModel):
    warehouse_id: str
    sku:          str

class GetOpenOrdersArgs(BaseModel):
    warehouse_id: str
    sku:          str

class GetHubSurplusArgs(BaseModel):
    sku: str

class GetAlertContextArgs(BaseModel):
    warehouse_id: str
    sku:          str
    limit:        int = Field(default=10, ge=1, le=50)

class SearchMemoryArgs(BaseModel):
    key:   str
    limit: int = Field(default=5, ge=1, le=20)

class CalcOrderQuantityArgs(BaseModel):
    warehouse_id:      str
    sku:               str
    ema_demand:        float
    sim_day_seconds:   int   = 60
    opening_days_cover: float = 15.0
    safety_factor:     float = 1.2
    lead_time_days_max: int  = 7

class EstimateCostArgs(BaseModel):
    sku:      str
    quantity: int

class ProposeReplenishmentArgs(BaseModel):
    warehouse_id: str
    sku:          str
    quantity:     int
    rationale:    str

class ProposeTransferArgs(BaseModel):
    from_warehouse_id: str
    to_warehouse_id:   str
    sku:               str
    quantity:          int
    rationale:         str

class EscalateArgs(BaseModel):
    warehouse_id: str
    sku:          str
    reason:       str

class WriteReportArgs(BaseModel):
    scope:       str
    text:        str
    groundedness: float = Field(default=1.0, ge=0.0, le=1.0)


# ──────────────────────────────────────────────────────────────────────────────
# Tool functions
# ──────────────────────────────────────────────────────────────────────────────

def get_stock(args: dict[str, Any], conn: psycopg.Connection) -> dict[str, Any]:
    a = GetStockArgs(**args)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT stock, ts FROM stock_levels WHERE warehouse_id=%s AND sku=%s "
            "ORDER BY ts DESC LIMIT 1",
            (a.warehouse_id, a.sku),
        )
        row = cur.fetchone()
    if row:
        return {"warehouse_id": a.warehouse_id, "sku": a.sku, "stock": row[0], "as_of": str(row[1])}
    return {"warehouse_id": a.warehouse_id, "sku": a.sku, "stock": None, "as_of": None}


def get_window_history(args: dict[str, Any], conn: psycopg.Connection) -> list[dict[str, Any]]:
    a = GetWindowHistoryArgs(**args)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT window_start, window_end, outbound, inbound, avg_demand FROM window_metrics "
            "WHERE warehouse_id=%s AND sku=%s ORDER BY window_start DESC LIMIT %s",
            (a.warehouse_id, a.sku, a.n_windows),
        )
        rows = cur.fetchall()
    return [{"window_start": str(r[0]), "window_end": str(r[1]),
             "outbound": r[2], "inbound": r[3], "avg_demand": r[4]} for r in rows]


def get_forecast(args: dict[str, Any], conn: psycopg.Connection) -> list[dict[str, Any]]:
    a = GetForecastArgs(**args)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT horizon_windows, predicted_units, made_at_window FROM demand_forecasts "
            "WHERE warehouse_id=%s AND sku=%s ORDER BY made_at_window DESC LIMIT 10",
            (a.warehouse_id, a.sku),
        )
        rows = cur.fetchall()
    return [{"horizon": r[0], "predicted_units": r[1], "made_at": str(r[2])} for r in rows]


def get_stockout_risk(args: dict[str, Any], conn: psycopg.Connection) -> dict[str, Any]:
    a = GetStockoutRiskArgs(**args)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT risk, current_stock, forecast_units, horizon_windows, ts FROM stockout_risk "
            "WHERE warehouse_id=%s AND sku=%s ORDER BY ts DESC LIMIT 1",
            (a.warehouse_id, a.sku),
        )
        row = cur.fetchone()
    if row:
        return {"risk": row[0], "current_stock": row[1], "forecast_units": row[2],
                "horizon_windows": row[3], "as_of": str(row[4])}
    return {"risk": None, "current_stock": None}


def get_open_orders(args: dict[str, Any], conn: psycopg.Connection) -> list[dict[str, Any]]:
    a = GetOpenOrdersArgs(**args)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT action_id, action_type, quantity, status, eta FROM agent_orders "
            "WHERE warehouse_id=%s AND sku=%s AND status NOT IN ('ARRIVED','REJECTED')",
            (a.warehouse_id, a.sku),
        )
        rows = cur.fetchall()
    return [{"action_id": str(r[0]), "type": r[1], "quantity": r[2],
             "status": r[3], "eta": str(r[4])} for r in rows]


def get_hub_surplus(args: dict[str, Any], conn: psycopg.Connection) -> list[dict[str, Any]]:
    a = GetHubSurplusArgs(**args)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT warehouse_id, stock FROM stock_levels "
            "WHERE sku=%s AND ts = (SELECT MAX(ts) FROM stock_levels WHERE sku=%s)",
            (a.sku, a.sku),
        )
        rows = cur.fetchall()
    return [{"warehouse_id": r[0], "stock": r[1]} for r in rows]


def get_alert_context(args: dict[str, Any], conn: psycopg.Connection) -> list[dict[str, Any]]:
    a = GetAlertContextArgs(**args)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT ts, alert_type, origin, severity, message FROM alerts "
            "WHERE warehouse_id=%s AND sku=%s ORDER BY ts DESC LIMIT %s",
            (a.warehouse_id, a.sku, a.limit),
        )
        rows = cur.fetchall()
    return [{"ts": str(r[0]), "type": r[1], "origin": r[2],
             "severity": r[3], "message": r[4]} for r in rows]


def search_memory(args: dict[str, Any], conn: psycopg.Connection) -> list[dict[str, Any]]:
    a = SearchMemoryArgs(**args)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT key, lesson, outcome, created_at FROM agent_memory "
            "WHERE key=%s ORDER BY created_at DESC LIMIT %s",
            (a.key, a.limit),
        )
        rows = cur.fetchall()
    return [{"key": r[0], "lesson": r[1], "outcome": r[2], "created_at": str(r[3])} for r in rows]


def calc_order_quantity(args: dict[str, Any]) -> dict[str, Any]:
    """Pure arithmetic — no DB needed. AGENTS.md §5.5.5."""
    a = CalcOrderQuantityArgs(**args)
    d = a.ema_demand  # EMA demand per second
    order_up_to = int(a.opening_days_cover * d * a.sim_day_seconds)
    rop         = int(a.safety_factor * d * a.lead_time_days_max * a.sim_day_seconds)
    quantity    = max(1, order_up_to)
    return {"order_up_to": order_up_to, "rop": rop, "recommended_quantity": quantity}


def estimate_cost_inr(args: dict[str, Any], conn: psycopg.Connection) -> dict[str, Any]:
    a = EstimateCostArgs(**args)
    with conn.cursor() as cur:
        cur.execute("SELECT selling_price_inr FROM sku_catalog WHERE sku=%s", (a.sku,))
        row = cur.fetchone()
    price = float(row[0]) if row else 0.0
    cost_ratio = 0.7  # ASSUMPTION
    return {"quantity": a.quantity, "selling_price_inr": price,
            "estimated_cost_inr": round(a.quantity * price * cost_ratio, 2)}


# ──────────────────────────────────────────────────────────────────────────────
# Tool schemas for the LLM
# ──────────────────────────────────────────────────────────────────────────────

TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "get_stock",
            "description": "Get current simulated stock level for a (warehouse, sku) key.",
            "parameters": GetStockArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_window_history",
            "description": "Get recent window metrics for a (warehouse, sku) key.",
            "parameters": GetWindowHistoryArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_forecast",
            "description": "Get ML demand forecasts for a (warehouse, sku) key.",
            "parameters": GetForecastArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_stockout_risk",
            "description": "Get ML stock-out risk for a (warehouse, sku) key.",
            "parameters": GetStockoutRiskArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_open_orders",
            "description": "Get open replenishment orders and transfers for a key.",
            "parameters": GetOpenOrdersArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_hub_surplus",
            "description": "Get stock levels across all hubs for a given SKU.",
            "parameters": GetHubSurplusArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_alert_context",
            "description": "Get recent alerts for a (warehouse, sku) key.",
            "parameters": GetAlertContextArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "search_memory",
            "description": "Retrieve past lessons from agent memory by key.",
            "parameters": SearchMemoryArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "calc_order_quantity",
            "description": "Calculate recommended order quantity using reorder-point formula.",
            "parameters": CalcOrderQuantityArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "estimate_cost_inr",
            "description": "Estimate order cost in rupees (proxy cost = selling_price × 0.7).",
            "parameters": EstimateCostArgs.model_json_schema(),
        },
    },
]

WRITE_TOOL_SCHEMAS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "propose_replenishment",
            "description": "Create a replenishment proposal (guarded write). Does NOT execute immediately.",
            "parameters": ProposeReplenishmentArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "propose_transfer",
            "description": "Create a stock transfer proposal between hubs (guarded write).",
            "parameters": ProposeTransferArgs.model_json_schema(),
        },
    },
    {
        "type": "function",
        "function": {
            "name": "escalate_to_human",
            "description": "Escalate an incident to a human operator.",
            "parameters": EscalateArgs.model_json_schema(),
        },
    },
]
