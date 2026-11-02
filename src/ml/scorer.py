"""
src/ml/scorer.py
──────────────────
Online ML scorer — consumer group `ml-scorer`.

Reads `inventory-features`, scores each message with the Isolation Forest
and demand forecaster, writes results to TimescaleDB, and publishes ML alerts
to `inventory-alerts`. Commits offsets only after idempotent DB writes.

AGENTS.md §6.2 "ML scorer"

CLI:
  python -m src.ml.scorer
"""
from __future__ import annotations

import json
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import psycopg

from config.settings import settings as _settings
from src.common.logging_setup import get_logger, setup_logging
from src.common.models import Alert, AlertOrigin, AlertSeverity, AlertType
from src.common.kafka_utils import make_producer, make_consumer, safe_flush
from src.ml.features import (
    FEATURE_HASH,
    FORECAST_FEATURE_NAMES,
    WARMUP_WINDOWS,
    compute_anomaly_features,
    compute_forecast_features,
)

log = get_logger(__name__)
_running = True


def _handle_signal(sig, frame) -> None:  # noqa: ANN001
    global _running
    _running = False


# ──────────────────────────────────────────────────────────────────────────────
# Model loading
# ──────────────────────────────────────────────────────────────────────────────

def _load_models(model_dir: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    registry_path = model_dir / "registry.json"
    if not registry_path.exists():
        raise FileNotFoundError(f"models/registry.json not found in {model_dir}")
    registry = json.loads(registry_path.read_text())

    anomaly_path  = Path(registry["anomaly"]["path"])
    forecast_path = Path(registry["forecast"]["path"])

    anomaly_payload  = joblib.load(anomaly_path)
    forecast_payload = joblib.load(forecast_path)

    # Feature hash check
    for name, payload in [("anomaly", anomaly_payload), ("forecast", forecast_payload)]:
        stored = payload["metadata"].get("feature_hash", "")
        if stored != FEATURE_HASH:
            raise RuntimeError(
                f"{name} model feature hash mismatch: "
                f"stored={stored[:8]} current={FEATURE_HASH[:8]}"
            )

    log.info("models loaded",
             anomaly=anomaly_payload["metadata"]["version"],
             forecast=forecast_payload["metadata"]["version"])
    return anomaly_payload, forecast_payload


# ──────────────────────────────────────────────────────────────────────────────
# DB helpers (idempotent upserts)
# ──────────────────────────────────────────────────────────────────────────────

def _db_write_scores(conn, msg: dict, score: float, threshold: float, is_anomaly: bool, model_version: str) -> None:
    sql = """
        INSERT INTO anomaly_scores
            (window_start, warehouse_id, sku, score, threshold, is_anomaly, model_version, scored_at, ingest_ts)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,now())
        ON CONFLICT (window_start, warehouse_id, sku, model_version)
        DO UPDATE SET score=EXCLUDED.score, threshold=EXCLUDED.threshold,
                      is_anomaly=EXCLUDED.is_anomaly, scored_at=EXCLUDED.scored_at,
                      ingest_ts=now()
    """
    with conn.cursor() as cur:
        cur.execute(sql, (
            msg["window_start"], msg["warehouse_id"], msg["sku"],
            score, threshold, is_anomaly, model_version,
            datetime.now(timezone.utc),
        ))


def _db_write_forecasts(conn, msg: dict, preds: list[float], model_version: str) -> None:
    sql = """
        INSERT INTO demand_forecasts
            (made_at_window, horizon_windows, warehouse_id, sku, predicted_units, model_version, ingest_ts)
        VALUES (%s,%s,%s,%s,%s,%s,now())
        ON CONFLICT (made_at_window, horizon_windows, warehouse_id, sku, model_version)
        DO UPDATE SET predicted_units=EXCLUDED.predicted_units, ingest_ts=now()
    """
    with conn.cursor() as cur:
        for h, pred in enumerate(preds, start=1):
            cur.execute(sql, (
                msg["window_start"], h, msg["warehouse_id"], msg["sku"],
                round(pred, 2), model_version,
            ))


def _db_write_stockout_risk(conn, msg: dict, risk: float, forecast_units: float,
                              model_version: str, horizon_windows: int) -> None:
    sql = """
        INSERT INTO stockout_risk
            (ts, warehouse_id, sku, current_stock, forecast_units, risk,
             horizon_windows, model_version, ingest_ts)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,now())
        ON CONFLICT (ts, warehouse_id, sku, model_version)
        DO UPDATE SET forecast_units=EXCLUDED.forecast_units, risk=EXCLUDED.risk,
                      ingest_ts=now()
    """
    with conn.cursor() as cur:
        cur.execute(sql, (
            msg["window_start"], msg["warehouse_id"], msg["sku"],
            int(msg.get("stock_end", 0)), round(forecast_units, 2),
            round(risk, 4), horizon_windows, model_version,
        ))


# ──────────────────────────────────────────────────────────────────────────────
# Alert publishing
# ──────────────────────────────────────────────────────────────────────────────

def _publish_alert(producer, alert: Alert, topic: str) -> None:
    producer.produce(
        topic=topic,
        key=alert.sku.encode(),
        value=alert.to_kafka_value(),
    )


# ──────────────────────────────────────────────────────────────────────────────
# Main scorer loop
# ──────────────────────────────────────────────────────────────────────────────

def run_scorer(model_dir: Path = Path("models")) -> None:
    setup_logging("INFO")
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    if not _settings.ml_enabled:
        log.info("ML_ENABLED=false — scorer not starting")
        return

    anomaly_payload, forecast_payload = _load_models(model_dir)
    anomaly_model    = anomaly_payload["model"]
    anomaly_thresh   = float(anomaly_payload["metadata"]["threshold"])
    anomaly_version  = anomaly_payload["metadata"]["version"]
    forecast_model   = forecast_payload["model"]
    residual_tables  = forecast_payload["residual_tables"]
    forecast_version = forecast_payload["metadata"]["version"]
    max_horizon      = int(forecast_payload["metadata"]["max_horizon"])

    consumer = make_consumer(
        group_id=_settings.group_ml_scorer,
        topics=[_settings.topic_features],
        auto_offset_reset="earliest",
    )
    producer = make_producer()

    dsn = _settings.database_url
    scored = 0

    try:
        with psycopg.connect(dsn, autocommit=False) as conn:
            while _running:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    log.error("consumer error", error=str(msg.error()))
                    continue

                try:
                    rec: dict = json.loads(msg.value())
                except Exception as exc:
                    log.warning("bad feature message", error=str(exc))
                    consumer.commit(asynchronous=False)
                    continue

                lags = rec.get("lags_outbound", [])
                if isinstance(lags, str):
                    lags = json.loads(lags)
                if len(lags) < WARMUP_WINDOWS:
                    consumer.commit(asynchronous=False)
                    continue

                # ── Anomaly scoring ───────────────────────────────────────────
                x_anomaly = compute_anomaly_features(rec).reshape(1, -1)
                raw_score = float(-anomaly_model.decision_function(x_anomaly)[0])
                is_anomaly = raw_score >= anomaly_thresh

                # ── Demand forecasting + stock-out risk ───────────────────────
                sku_weight = 1.0  # TODO: load from params at startup
                preds: list[float] = []
                for h in range(1, max_horizon + 1):
                    x_fc = compute_forecast_features(rec, horizon=h, sku_weight=sku_weight).reshape(1, -1)
                    preds.append(float(forecast_model.predict(x_fc)[0]))

                # Bootstrap risk = P(cumulative demand >= current stock)
                stock_end = int(rec.get("stock_end", 0))
                n_bootstrap = 500
                rng = np.random.default_rng()
                cumulative_preds = []
                for _ in range(n_bootstrap):
                    cum = 0.0
                    for h, pred in enumerate(preds, start=1):
                        resids = residual_tables.get(h, [0.0])
                        cum += pred + float(rng.choice(resids))
                    cumulative_preds.append(cum)
                risk = float(np.mean(np.array(cumulative_preds) >= stock_end))

                # ── DB writes (idempotent) ────────────────────────────────────
                _db_write_scores(conn, rec, raw_score, anomaly_thresh, is_anomaly, anomaly_version)
                _db_write_forecasts(conn, rec, preds, forecast_version)
                _db_write_stockout_risk(conn, rec, risk, sum(preds), forecast_version, max_horizon)
                conn.commit()

                # ── Commit offset AFTER DB write ──────────────────────────────
                consumer.commit(asynchronous=False)
                scored += 1

                # ── Publish ML alerts ─────────────────────────────────────────
                ts = datetime.now(timezone.utc)
                if is_anomaly:
                    sev = AlertSeverity.CRITICAL if raw_score > anomaly_thresh * 2 else AlertSeverity.WARNING
                    alert = Alert(
                        ts=ts, warehouse_id=rec["warehouse_id"], sku=rec["sku"],
                        alert_type=AlertType.ML_ANOMALY, origin=AlertOrigin.ML,
                        severity=sev,
                        message=f"IsolationForest score={raw_score:.3f} threshold={anomaly_thresh:.3f}",
                    )
                    _publish_alert(producer, alert, _settings.topic_alerts)

                risk_threshold = float(os.environ.get("RISK_ALERT_THRESHOLD", "0.8"))
                if risk >= risk_threshold:
                    alert = Alert(
                        ts=ts, warehouse_id=rec["warehouse_id"], sku=rec["sku"],
                        alert_type=AlertType.ML_STOCKOUT_RISK, origin=AlertOrigin.ML,
                        severity=AlertSeverity.CRITICAL,
                        message=f"Stockout risk={risk:.2%} horizon={max_horizon}w stock={stock_end}",
                    )
                    _publish_alert(producer, alert, _settings.topic_alerts)

                producer.poll(0)

                if scored % 100 == 0:
                    log.info("scorer progress", scored=scored)

    finally:
        consumer.close()
        safe_flush(producer)
        log.info("scorer stopped", scored=scored)


if __name__ == "__main__":
    run_scorer()
