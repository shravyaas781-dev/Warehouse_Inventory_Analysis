"""
src/ml/train_anomaly.py
────────────────────────
Train an Isolation Forest anomaly detector on baseline training features.
Thresholds are chosen on the validation run so FPR ≤ ANOMALY_FPR_TARGET.

Outputs: models/anomaly_<UTC_timestamp>.joblib  +  models/registry.json

AGENTS.md §6.2 "Anomaly detection"

CLI:
  python -m src.ml.train_anomaly \\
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
from sklearn.ensemble import IsolationForest

from config.settings import settings as _settings
from src.common.logging_setup import get_logger, setup_logging
from src.ml.features import (
    ANOMALY_FEATURE_NAMES,
    FEATURE_HASH,
    compute_anomaly_features,
)

log = get_logger(__name__)

WARMUP_WINDOWS = 6   # skip keys with fewer windows than this


def _build_matrix(df: pd.DataFrame) -> np.ndarray:
    """Compute feature matrix from a DataFrame of FeatureMessage rows."""
    rows = []
    for _, row in df.iterrows():
        feats = compute_anomaly_features(row.to_dict())
        rows.append(feats)
    return np.stack(rows, axis=0).astype(np.float32)


def _choose_threshold(scores: np.ndarray, fpr_target: float) -> float:
    """
    Choose the decision threshold such that FPR ≤ fpr_target on a baseline
    (all-negative) dataset. Higher IsolationForest score = more anomalous.
    """
    # IsolationForest decision_function: lower = more anomalous.
    # We convert: anomaly_score = -decision_function, so higher = more anomalous.
    sorted_scores = np.sort(scores)[::-1]
    threshold_idx = max(0, int(len(sorted_scores) * fpr_target) - 1)
    return float(sorted_scores[threshold_idx])


def train_anomaly(
    train_path: Path,
    val_path:   Path,
    model_dir:  Path,
    fpr_target: float,
    seed:       int,
) -> Path:
    log.info("loading training data", path=str(train_path))
    train_df = pd.read_parquet(train_path)
    val_df   = pd.read_parquet(val_path)

    # Filter warmed-up keys: keep only windows where lags_outbound has 6 entries
    def _is_warmed(row: pd.Series) -> bool:
        lags = row.get("lags_outbound", [])
        if isinstance(lags, str):
            lags = json.loads(lags)
        return len(lags) >= WARMUP_WINDOWS

    train_df = train_df[train_df.apply(_is_warmed, axis=1)].reset_index(drop=True)
    val_df   = val_df[val_df.apply(_is_warmed, axis=1)].reset_index(drop=True)
    log.info("training matrix", rows=len(train_df), val_rows=len(val_df))

    X_train = _build_matrix(train_df)
    X_val   = _build_matrix(val_df)

    model = IsolationForest(
        n_estimators=200,
        max_samples="auto",
        contamination=0.01,
        random_state=seed,
        n_jobs=-1,
    )
    model.fit(X_train)

    # Anomaly score: -decision_function (higher = more anomalous)
    val_scores = -model.decision_function(X_val)
    threshold  = _choose_threshold(val_scores, fpr_target)

    val_flags  = (val_scores >= threshold).mean()
    log.info("threshold chosen", threshold=threshold, val_fpr=round(float(val_flags), 4))

    # Save model
    model_dir.mkdir(parents=True, exist_ok=True)
    ts      = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    version = f"anomaly_{ts}"
    out_path = model_dir / f"{version}.joblib"

    payload = {
        "model":       model,
        "threshold":   threshold,
        "metadata": {
            "version":       version,
            "feature_names": ANOMALY_FEATURE_NAMES,
            "feature_hash":  FEATURE_HASH,
            "train_path":    str(train_path),
            "val_path":      str(val_path),
            "fpr_target":    fpr_target,
            "val_fpr":       float(val_flags),
            "sklearn_version": __import__("sklearn").__version__,
            "trained_at":    ts,
        },
    }
    joblib.dump(payload, out_path)

    # Update registry
    _update_registry(model_dir, version, "anomaly", out_path)
    log.info("anomaly model saved", path=str(out_path))
    return out_path


def _update_registry(model_dir: Path, version: str, kind: str, model_path: Path) -> None:
    registry_path = model_dir / "registry.json"
    registry: dict[str, Any] = {}
    if registry_path.exists():
        registry = json.loads(registry_path.read_text())
    registry[kind] = {"version": version, "path": str(model_path)}
    registry_path.write_text(json.dumps(registry, indent=2))


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Train Isolation Forest anomaly detector")
    p.add_argument("--train",      default="data/ml/baseline_train_features.parquet")
    p.add_argument("--val",        default="data/ml/baseline_val_features.parquet")
    p.add_argument("--model-dir",  default="models")
    p.add_argument("--fpr-target", type=float, default=0.01)
    p.add_argument("--seed",       type=int,   default=42)
    return p


if __name__ == "__main__":
    setup_logging("INFO")
    args = _build_parser().parse_args()
    train_anomaly(
        Path(args.train), Path(args.val),
        Path(args.model_dir), args.fpr_target, args.seed,
    )
