"""
src/ml/train_forecast.py
─────────────────────────
Train a demand forecaster (HistGradientBoostingRegressor) and compute
bootstrapped residual tables for stock-out risk estimation.

One global model with `horizon` as a feature (multi-horizon, one model).
Residual tables are computed on the validation set, per horizon.

Outputs: models/forecast_<UTC_timestamp>.joblib  +  models/registry.json

AGENTS.md §6.2 "Demand forecasting and stock-out risk"

CLI:
  python -m src.ml.train_forecast \\
      --train data/ml/baseline_train_features.parquet \\
      --val   data/ml/baseline_val_features.parquet
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

from config.settings import settings as _settings
from src.common.logging_setup import get_logger, setup_logging
from src.ml.features import (
    FEATURE_HASH,
    FORECAST_FEATURE_NAMES,
    WARMUP_WINDOWS,
    compute_forecast_features,
)

log = get_logger(__name__)


def _build_xy(
    df: pd.DataFrame,
    max_horizon: int,
    sku_weights: dict[str, float],
) -> tuple[np.ndarray, np.ndarray]:
    """Build (X, y) for all (row, horizon) pairs."""
    X_rows, y_rows = [], []
    for _, row in df.iterrows():
        lags = row.get("lags_outbound", [])
        if isinstance(lags, str):
            lags = json.loads(lags)
        if len(lags) < WARMUP_WINDOWS:
            continue
        sku_w = float(sku_weights.get(str(row.get("sku", "")), 1.0))
        for h in range(1, max_horizon + 1):
            x = compute_forecast_features(row.to_dict(), horizon=h, sku_weight=sku_w)
            # Target: the actual outbound units for this row as a proxy for h=1;
            # for h>1 we use the lag at position h-1 if available.
            target = float(row.get("outbound_units", 0)) if h == 1 else float(lags[h - 2]) if h - 2 < len(lags) else float(row.get("outbound_units", 0))
            X_rows.append(x)
            y_rows.append(target)
    return np.stack(X_rows).astype(np.float32), np.array(y_rows, dtype=np.float32)


def train_forecast(
    train_path:  Path,
    val_path:    Path,
    model_dir:   Path,
    max_horizon: int,
    n_bootstrap: int,
    seed:        int,
    params_path: Path | None = None,
) -> Path:
    # Load sku weights from params.json
    sku_weights: dict[str, float] = {}
    if params_path is None:
        params_path = Path("config/params.json")
    if params_path.exists():
        with params_path.open() as f:
            p = json.load(f)
            sku_weights = p.get("sku_weights", {})

    log.info("loading data", train=str(train_path), val=str(val_path))
    train_df = pd.read_parquet(train_path)
    val_df   = pd.read_parquet(val_path)

    X_train, y_train = _build_xy(train_df, max_horizon, sku_weights)
    X_val,   y_val   = _build_xy(val_df,   max_horizon, sku_weights)
    log.info("matrix sizes", train=X_train.shape, val=X_val.shape)

    model = HistGradientBoostingRegressor(
        max_iter=200,
        learning_rate=0.05,
        max_depth=6,
        random_state=seed,
    )
    model.fit(X_train, y_train)

    # Compute per-horizon residuals on validation set for bootstrap risk
    rng = np.random.default_rng(seed)
    residual_tables: dict[int, list[float]] = {}
    for h in range(1, max_horizon + 1):
        mask = X_val[:, FORECAST_FEATURE_NAMES.index("horizon")] == h
        if not mask.any():
            residual_tables[h] = [0.0]
            continue
        preds = model.predict(X_val[mask])
        actuals = y_val[mask]
        resids  = (actuals - preds).tolist()
        residual_tables[h] = resids

    # Val metrics per horizon
    val_metrics: dict[int, dict[str, float]] = {}
    for h in range(1, max_horizon + 1):
        mask = X_val[:, FORECAST_FEATURE_NAMES.index("horizon")] == h
        if not mask.any():
            continue
        preds  = model.predict(X_val[mask])
        acts   = y_val[mask]
        mae    = float(np.mean(np.abs(preds - acts)))
        rmse   = float(np.sqrt(np.mean((preds - acts) ** 2)))
        denom  = float(np.sum(np.abs(acts)))
        wape   = float(np.sum(np.abs(preds - acts)) / denom) if denom > 0 else float("nan")
        val_metrics[h] = {"mae": round(mae, 4), "rmse": round(rmse, 4), "wape": round(wape, 4)}
        log.info("val metric", horizon=h, **val_metrics[h])

    # Save model
    model_dir.mkdir(parents=True, exist_ok=True)
    ts      = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    version = f"forecast_{ts}"
    out_path = model_dir / f"{version}.joblib"

    payload = {
        "model":            model,
        "residual_tables":  residual_tables,
        "metadata": {
            "version":        version,
            "feature_names":  FORECAST_FEATURE_NAMES,
            "feature_hash":   FEATURE_HASH,
            "train_path":     str(train_path),
            "val_path":       str(val_path),
            "max_horizon":    max_horizon,
            "val_metrics":    val_metrics,
            "sklearn_version": __import__("sklearn").__version__,
            "trained_at":     ts,
        },
    }
    joblib.dump(payload, out_path)

    # Registry
    registry_path = model_dir / "registry.json"
    registry: dict[str, Any] = {}
    if registry_path.exists():
        registry = json.loads(registry_path.read_text())
    registry["forecast"] = {"version": version, "path": str(out_path)}
    registry_path.write_text(json.dumps(registry, indent=2))

    log.info("forecast model saved", path=str(out_path))
    return out_path


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Train demand forecaster")
    p.add_argument("--train",       default="data/ml/baseline_train_features.parquet")
    p.add_argument("--val",         default="data/ml/baseline_val_features.parquet")
    p.add_argument("--model-dir",   default="models")
    p.add_argument("--max-horizon", type=int, default=5)
    p.add_argument("--n-bootstrap", type=int, default=500)
    p.add_argument("--seed",        type=int, default=42)
    return p


if __name__ == "__main__":
    setup_logging("INFO")
    args = _build_parser().parse_args()
    train_forecast(
        Path(args.train), Path(args.val),
        Path(args.model_dir), args.max_horizon,
        args.n_bootstrap, args.seed,
    )
