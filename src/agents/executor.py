"""
src/agents/executor.py
───────────────────────
Executor: reads approved actions from inventory-actions, applies them to
the shaper by publishing to inventory-actions (which the shaper consumes),
and listens for ACKs on inventory-action-acks.

AGENTS.md §6.3 "Executor + closed loop"
"""
from __future__ import annotations

import json
import signal
from datetime import datetime, timezone

import psycopg

from config.settings import settings as _settings
from src.common.kafka_utils import make_consumer, make_producer, safe_flush
from src.common.logging_setup import get_logger, setup_logging

log = get_logger(__name__)
_running = True


def _handle_signal(sig, frame) -> None:
    global _running
    _running = False


def _update_action_status(conn: psycopg.Connection, action_id: str, status: str) -> None:
    sql = """
        UPDATE agent_orders SET status=%s, updated_at=now()
        WHERE action_id=%s
    """
    with conn.cursor() as cur:
        cur.execute(sql, (status, action_id))
    conn.commit()


def run_executor() -> None:
    setup_logging("INFO")
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    if not _settings.agents_enabled:
        log.info("AGENTS_ENABLED=false — executor not starting")
        return

    # Consumer for ACKs from the shaper
    ack_consumer = make_consumer(
        group_id=_settings.group_agent + "-ack",
        topics=[_settings.topic_action_acks],
        auto_offset_reset="latest",
    )

    processed = 0
    log.info("executor started, listening for ACKs")

    try:
        with psycopg.connect(_settings.database_url, autocommit=False) as conn:
            while _running:
                msg = ack_consumer.poll(1.0)
                if msg is None or msg.error():
                    continue
                try:
                    ack = json.loads(msg.value())
                    action_id = ack.get("action_id", "")
                    status    = ack.get("status", "ARRIVED")
                    _update_action_status(conn, action_id, status)
                    log.info("action ACK received", action_id=action_id, status=status)
                    ack_consumer.commit(asynchronous=False)
                    processed += 1
                except Exception as exc:
                    log.warning("bad ACK message", error=str(exc))
    finally:
        ack_consumer.close()
        log.info("executor stopped", processed=processed)


if __name__ == "__main__":
    run_executor()
