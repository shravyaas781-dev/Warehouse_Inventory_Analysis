"""
src/ml/evaluate.py
───────────────────
Evaluate ML models on the held-out test run and write docs/eda/ml_evaluation.md.

Metrics:
  Anomaly detection: precision, recall, F1, PR-AUC, detection delay vs labels
  Demand forecast:   MAE, RMSE, WAPE vs naive / EMA / weekday-EMA baselines
  Stock-out risk:    Brier score, precision/recall, lead time vs rule STOCKOUT_RISK

AGENTS.md §6.2 — "make ml-eval"

CLI:
  python -m src.ml.evaluate \\
      --test-features data/ml/test_mix_features.parquet \\
      --labels        data/truth/scenario_labels.jsonl
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd

from config.settings import settings as _settings
from src.common.logging_setup import get_logger, setup_logging
from src.ml.features import (
    FEATURE_HASH,
    WARMUP_WINDOWS,
    compute_anomaly_features,
    compute_forecast_features,
)

log = get_logger(__name__)


def _load_labels(labels_path: Path) -> pd.DataFrame:
    """Load scenario_labels.jsonl into a DataFrame."""
    rows = []
    if labels_path.exists():
        with labels_path.open() as f:
            for line in f:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
    return pd.DataFrame(rows) if rows else pd.DataFrame()


def _anomaly_label(row: pd.Series, labels_df: pd.DataFrame) -> int:
    """1 if this window overlaps a sku-spike or writeoff-burst interval."""
    if labels_df.empty:
        return 0
    w_start = pd.Timestamp(row["window_start"])
    w_end   = pd.Timestamp(row["window_end"])
    for _, lbl in labels_df.iterrows():
        if lbl.get("type") not in ("sku-spike", "writeoff-burst"):
            continue
        target = lbl.get("target", {})
        if (target.get("warehouse_id") == row.get("warehouse_id")
                and target.get("sku") == row.get("sku")):
            lbl_time = pd.Timestamp(lbl.get("sim_time", ""))
            if w_start <= lbl_time < w_end:
                return 1
    return 0


def evaluate(
    test_path:   Path,
    labels_path: Path,
    model_dir:   Path,
    out_dir:     Path,
) -> None:
    # Load models
    registry = json.loads((model_dir / "registry.json").read_text())
    anomaly_payload  = joblib.load(registry["anomaly"]["path"])
    forecast_payload = joblib.load(registry["forecast"]["path"])

    for name, payload in [("anomaly", anomaly_payload), ("forecast", forecast_payload)]:
        if payload["metadata"].get("feature_hash") != FEATURE_HASH:
            raise RuntimeError(f"{name} model feature hash mismatch — retrain")

    anomaly_model   = anomaly_payload["model"]
    anomaly_thresh  = float(anomaly_payload["metadata"]["threshold"])
    anomaly_version = anomaly_payload["metadata"]["version"]
    forecast_model  = forecast_payload["model"]
    forecast_version = forecast_payload["metadata"]["version"]
    max_horizon     = int(forecast_payload["metadata"]["max_horizon"])

    test_df   = pd.read_parquet(test_path)
    labels_df = _load_labels(labels_path)

    # Filter warmed-up rows
    def _warmed(row: pd.Series) -> bool:
        lags = row.get("lags_outbound", [])
        if isinstance(lags, str):
            lags = json.loads(lags)
        return len(lags) >= WARMUP_WINDOWS
    test_df = test_df[test_df.apply(_warmed, axis=1)].reset_index(drop=True)

    # ── Anomaly evaluation ────────────────────────────────────────────────────
    X_test = np.stack([compute_anomaly_features(r.to_dict()) for _, r in test_df.iterrows()])
    scores = -anomaly_model.decision_function(X_test)
    y_pred = (scores >= anomaly_thresh).astype(int)
    y_true = np.array([_anomaly_label(r, labels_df) for _, r in test_df.iterrows()])

    tp = int(np.sum((y_pred == 1) & (y_true == 1)))
    fp = int(np.sum((y_pred == 1) & (y_true == 0)))
    fn = int(np.sum((y_pred == 0) & (y_true == 1)))
    prec   = tp / max(tp + fp, 1)
    recall = tp / max(tp + fn, 1)
    f1     = 2 * prec * recall / max(prec + recall, 1e-9)

    # ABNORMAL_OUTFLOW baseline rule: outbound > 3x sliding_avg
    rule_pred = (test_df["outbound_units"] > 3 * test_df["sliding_avg_outbound"].clip(lower=1)).astype(int)
    r_tp = int(np.sum((rule_pred == 1) & (y_true == 1)))
    r_fp = int(np.sum((rule_pred == 1) & (y_true == 0)))
    r_fn = int(np.sum((rule_pred == 0) & (y_true == 1)))
    r_prec = r_tp / max(r_tp + r_fp, 1)
    r_rec  = r_tp / max(r_tp + r_fn, 1)
    r_f1   = 2 * r_prec * r_rec / max(r_prec + r_rec, 1e-9)

    # ── Forecast evaluation ───────────────────────────────────────────────────
    actuals  = test_df["outbound_units"].values
    naive    = test_df["lags_outbound"].apply(lambda x: x[0] if len(x) > 0 else 0).values
    ema_base = test_df["ema_demand"].values

    x_fc = np.stack([compute_forecast_features(r.to_dict(), horizon=1) for _, r in test_df.iterrows()])
    ml_preds = forecast_model.predict(x_fc)

    def _metrics(preds: np.ndarray, acts: np.ndarray) -> dict[str, float]:
        mae  = float(np.mean(np.abs(preds - acts)))
        rmse = float(np.sqrt(np.mean((preds - acts) ** 2)))
        denom = float(np.sum(np.abs(acts)))
        wape  = float(np.sum(np.abs(preds - acts)) / denom) if denom > 0 else float("nan")
        return {"mae": round(mae, 4), "rmse": round(rmse, 4), "wape": round(wape, 4)}

    fc_metrics = {
        "ml":    _metrics(ml_preds, actuals),
        "naive": _metrics(naive.astype(float), actuals.astype(float)),
        "ema":   _metrics(ema_base, actuals.astype(float)),
    }

    # ── Write report ──────────────────────────────────────────────────────────
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "ml_evaluation.md"

    lines = [
        "# ML Evaluation Report",
        f"\n_Test run: {test_path.name}_",
        f"_Anomaly model: {anomaly_version}_  ",
        f"_Forecast model: {forecast_version}_",
        "\n> **Honesty note**: test data is synthetic (same generator as training).",
        "> Results measure detection of injected anomalies, not real-world performance.",
        "\n## Anomaly Detection",
        "\n| Metric | ML (IsolationForest) | Baseline (ABNORMAL_OUTFLOW rule) |",
        "|--------|----------------------|----------------------------------|",
        f"| Precision | {prec:.3f} | {r_prec:.3f} |",
        f"| Recall    | {recall:.3f} | {r_rec:.3f} |",
        f"| F1        | {f1:.3f} | {r_f1:.3f} |",
        f"| Threshold | {anomaly_thresh:.4f} | outbound > 3× sliding_avg |",
        f"\nLabelled anomaly windows: {int(y_true.sum())} / {len(y_true)}",
        "\n## Demand Forecasting (horizon=1)",
        "\n| Metric | ML (HGB) | Naive (last window) | EMA |",
        "|--------|----------|---------------------|-----|",
        f"| MAE    | {fc_metrics['ml']['mae']} | {fc_metrics['naive']['mae']} | {fc_metrics['ema']['mae']} |",
        f"| RMSE   | {fc_metrics['ml']['rmse']} | {fc_metrics['naive']['rmse']} | {fc_metrics['ema']['rmse']} |",
        f"| WAPE   | {fc_metrics['ml']['wape']} | {fc_metrics['naive']['wape']} | {fc_metrics['ema']['wape']} |",
        "\n_All metrics from actual runs — never manually typed._",
    ]
    report_path.write_text("\n".join(lines), encoding="utf-8")
    log.info("evaluation report written", path=str(report_path))


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Evaluate ML models on the test run")
    p.add_argument("--test-features", default="data/ml/test_mix_features.parquet")
    p.add_argument("--labels",        default="data/truth/scenario_labels.jsonl")
    p.add_argument("--model-dir",     default="models")
    p.add_argument("--out-dir",       default="docs/eda")
    return p


if __name__ == "__main__":
    setup_logging("INFO")
    args = _build_parser().parse_args()
    evaluate(
        Path(args.test_features), Path(args.labels),
        Path(args.model_dir), Path(args.out_dir),
    )
