"""
src/ml/export.py
──────────────────
Export inventory-features messages (from the earliest offset) to a Parquet
file for offline ML training, validation, and evaluation.

Reads from `inventory-features` without committing offsets (group: ml-export).
Stops at the high-water mark or after an idle timeout.

AGENTS.md §6.2 — "make ml-export RUN=<name>"

CLI:
  python -m src.ml.export --run baseline_train [--output data/ml/]
"""
from __future__ import annotations

import argparse
import json
import signal
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from confluent_kafka import Consumer, KafkaError

from config.settings import settings as _settings
from src.common.logging_setup import get_logger, setup_logging

log = get_logger(__name__)
_running = True


def _handle_signal(sig, frame) -> None:  # noqa: ANN001
    global _running
    _running = False


def export_features(run_name: str, output_dir: Path, idle_timeout_s: float = 30.0) -> Path:
    """
    Consume all messages from `inventory-features` (earliest, no commit)
    and write them as a Parquet file to output_dir/<run_name>_features.parquet.

    Returns the output path.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / f"{run_name}_features.parquet"

    conf = {
        "bootstrap.servers": _settings.bootstrap_servers,
        "group.id":          f"ml-export-{run_name}-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    consumer = Consumer(conf)
    consumer.subscribe([_settings.topic_features])

    records: list[dict] = []
    last_msg_time = datetime.now(timezone.utc).timestamp()

    log.info("exporting features", run=run_name, topic=_settings.topic_features)

    try:
        while _running:
            msg = consumer.poll(1.0)
            if msg is None:
                idle = datetime.now(timezone.utc).timestamp() - last_msg_time
                if idle >= idle_timeout_s:
                    log.info("idle timeout reached, export done", idle_s=idle)
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error("consumer error", error=str(msg.error()))
                continue
            try:
                record = json.loads(msg.value())
                record["_partition"] = msg.partition()
                record["_offset"]    = msg.offset()
                records.append(record)
                last_msg_time = datetime.now(timezone.utc).timestamp()
            except Exception as exc:
                log.warning("could not parse feature message", error=str(exc))
    finally:
        consumer.close()

    if not records:
        log.warning("no feature messages received", run=run_name)
        out_path.write_text("[]")
        return out_path

    df = pd.DataFrame(records)
    df.to_parquet(out_path, index=False)
    log.info("features exported", rows=len(df), path=str(out_path))
    return out_path


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Export inventory-features to Parquet")
    p.add_argument("--run",    required=True, help="Run name (e.g. baseline_train)")
    p.add_argument("--output", default="data/ml", help="Output directory")
    p.add_argument("--idle-timeout", type=float, default=30.0,
                   help="Stop after this many seconds without a new message")
    return p


if __name__ == "__main__":
    setup_logging("INFO")
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    args = _build_parser().parse_args()
    export_features(args.run, Path(args.output), args.idle_timeout)
