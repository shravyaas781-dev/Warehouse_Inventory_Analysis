"""
src/ml/features.py
───────────────────
THE ONE feature definition shared by export, training, evaluation, and scoring.

No train/serve skew: this file is the single source of truth.
The scorer refuses to load a model whose feature hash differs from this code.

AGENTS.md §6.2
"""
from __future__ import annotations

import hashlib
import inspect
import math
from typing import Any

import numpy as np


# ──────────────────────────────────────────────────────────────────────────────
# Feature names  (order matters for model training / scoring)
# ──────────────────────────────────────────────────────────────────────────────

ANOMALY_FEATURE_NAMES: list[str] = [
    # Scale-free demand features
    "outflow_vs_sliding_avg",      # outbound / max(sliding_avg_outbound, 1)
    "outflow_zscore",              # (outbound - lag_mean) / max(lag_std, 1)
    # Inflow and write-off ratios vs stock
    "inbound_ratio",               # inbound / max(stock_end, 1)
    "writeoff_ratio",              # writeoff / max(stock_end, 1)
    # Cover and count
    "log1p_days_of_cover",         # log1p(days_of_cover)
    "event_count_log",             # log1p(event_count)
    # Weekday encoding (circular)
    "weekday_sin",                 # sin(2π * sim_weekday / 7)
    "weekday_cos",                 # cos(2π * sim_weekday / 7)
]

FORECAST_FEATURE_NAMES: list[str] = [
    # Lag features (6 windows)
    "lag_1", "lag_2", "lag_3", "lag_4", "lag_5", "lag_6",
    # Summary stats
    "lag_mean", "lag_std",
    "sliding_avg_outbound",
    "ema_demand",
    # Target window properties
    "horizon",          # forecast horizon in windows
    "weekday_sin",      # target window weekday encoding
    "weekday_cos",
    "sku_weight",       # from params.json (log-normalised)
]


# ──────────────────────────────────────────────────────────────────────────────
# Feature computation
# ──────────────────────────────────────────────────────────────────────────────

def compute_anomaly_features(msg: dict[str, Any]) -> np.ndarray:
    """
    Compute scale-free anomaly detection features from one FeatureMessage dict.

    Parameters
    ----------
    msg: dict matching FeatureMessage schema (AGENTS.md §6.2).

    Returns
    -------
    np.ndarray of shape (len(ANOMALY_FEATURE_NAMES),).
    """
    outbound  = float(msg.get("outbound_units", 0))
    inbound   = float(msg.get("inbound_units", 0))
    writeoff  = float(msg.get("writeoff_units", 0))
    stock_end = float(msg.get("stock_end", 0))
    ema       = float(msg.get("ema_demand", 0))
    doc       = float(msg.get("days_of_cover", 0))
    sliding   = float(msg.get("sliding_avg_outbound", 1))
    n_events  = float(msg.get("event_count", 0))
    weekday   = float(msg.get("sim_weekday", 0))
    lags      = [float(x) for x in msg.get("lags_outbound", [0] * 6)]

    lag_arr  = np.array(lags[:6]) if len(lags) >= 6 else np.array(lags + [0] * (6 - len(lags)))
    lag_mean = float(np.mean(lag_arr))
    lag_std  = float(np.std(lag_arr)) if lag_arr.std() > 0 else 1.0

    feats = np.array([
        outbound / max(sliding, 1.0),
        (outbound - lag_mean) / max(lag_std, 1.0),
        inbound  / max(stock_end, 1.0),
        writeoff / max(stock_end, 1.0),
        math.log1p(doc),
        math.log1p(n_events),
        math.sin(2 * math.pi * weekday / 7),
        math.cos(2 * math.pi * weekday / 7),
    ], dtype=np.float32)

    return feats


def compute_forecast_features(
    msg: dict[str, Any],
    horizon: int,
    sku_weight: float = 1.0,
    target_sim_weekday: int | None = None,
) -> np.ndarray:
    """
    Compute demand forecasting features from one FeatureMessage dict.

    Parameters
    ----------
    msg:
        FeatureMessage dict.
    horizon:
        Forecast horizon in windows (1 .. FORECAST_HORIZON_WINDOWS).
    sku_weight:
        Popularity weight from params.json (log-normalised).
    target_sim_weekday:
        Weekday of the target window; if None, inferred from msg + horizon.

    Returns
    -------
    np.ndarray of shape (len(FORECAST_FEATURE_NAMES),).
    """
    lags    = [float(x) for x in msg.get("lags_outbound", [0] * 6)]
    lag_arr = np.array(lags[:6]) if len(lags) >= 6 else np.array(lags + [0] * (6 - len(lags)))

    lag_mean = float(np.mean(lag_arr))
    lag_std  = float(np.std(lag_arr)) if lag_arr.std() > 0 else 1.0

    sliding = float(msg.get("sliding_avg_outbound", 1))
    ema     = float(msg.get("ema_demand", 0))

    if target_sim_weekday is None:
        target_sim_weekday = (int(msg.get("sim_weekday", 0)) + horizon) % 7
    wd_sin = math.sin(2 * math.pi * target_sim_weekday / 7)
    wd_cos = math.cos(2 * math.pi * target_sim_weekday / 7)

    log_sku_weight = math.log1p(sku_weight)

    feats = np.array([
        *lag_arr.tolist(),
        lag_mean, lag_std,
        sliding, ema,
        float(horizon),
        wd_sin, wd_cos,
        log_sku_weight,
    ], dtype=np.float32)

    return feats


# ──────────────────────────────────────────────────────────────────────────────
# Feature hash — saved with every model; scorer validates it on load
# ──────────────────────────────────────────────────────────────────────────────

def feature_hash() -> str:
    """
    SHA-256 of the source code of this module (excluding this function).
    Detects any change to the feature definition.
    """
    src = inspect.getsource(compute_anomaly_features) + inspect.getsource(compute_forecast_features)
    return hashlib.sha256(src.encode("utf-8")).hexdigest()


FEATURE_HASH: str = feature_hash()
