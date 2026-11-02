"""
src/agents/approvals.py
────────────────────────
Human-in-the-loop approval console for high-cost proposals.

Reads pending proposals from the `agent_incidents` table and prompts
a human operator to approve or reject each one via stdin.

AGENTS.md §6.3 "Human approval"

Usage (interactive):
  python -m src.agents.approvals
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import psycopg

from config.settings import settings as _settings
from src.common.kafka_utils import make_producer, safe_flush
from src.common.logging_setup import get_logger, setup_logging

log = get_logger(__name__)


def _fetch_pending(conn: psycopg.Connection) -> list[dict]:
    sql = """
        SELECT incident_id, warehouse_id, sku, cause, proposal, opened_at
        FROM agent_incidents
        WHERE status = 'PENDING_APPROVAL'
        ORDER BY opened_at
    """
    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()
    return [{"incident_id": r[0], "warehouse_id": r[1], "sku": r[2],
             "cause": r[3], "proposal": r[4], "opened_at": r[5]} for r in rows]


def _update_status(conn: psycopg.Connection, incident_id: str, status: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE agent_incidents SET status=%s, updated_at=now() WHERE incident_id=%s",
            (status, incident_id),
        )
    conn.commit()


def run_approvals() -> None:
    setup_logging("INFO")
    producer = make_producer()

    with psycopg.connect(_settings.database_url, autocommit=False) as conn:
        pending = _fetch_pending(conn)
        if not pending:
            print("No proposals pending human approval.")
            return

        print(f"\n{len(pending)} proposal(s) awaiting approval:\n")
        for item in pending:
            proposal = item.get("proposal") or {}
            if isinstance(proposal, str):
                try:
                    proposal = json.loads(proposal)
                except Exception:
                    pass

            print("=" * 60)
            print(f"  Incident  : {item['incident_id']}")
            print(f"  Hub / SKU : {item['warehouse_id']} / {item['sku']}")
            print(f"  Cause     : {item['cause']}")
            print(f"  Opened at : {item['opened_at']}")
            print(f"  Proposal  : {json.dumps(proposal, indent=4)}")
            print()

            choice = input("Approve? [y/n/skip]: ").strip().lower()
            if choice == "y":
                _update_status(conn, item["incident_id"], "ACTIONED")
                # Publish action
                payload = {
                    "action_id":    item["incident_id"],
                    "incident_id":  item["incident_id"],
                    "warehouse_id": item["warehouse_id"],
                    "sku":          item["sku"],
                    "action_type":  proposal.get("action_type", "REPLENISH_ORDER"),
                    "quantity":     proposal.get("quantity", 0),
                    "rationale":    "Human approved: " + proposal.get("rationale", ""),
                    "ts":           datetime.now(timezone.utc).isoformat(),
                }
                producer.produce(
                    topic=_settings.topic_actions,
                    key=f"{item['warehouse_id']}:{item['sku']}".encode(),
                    value=json.dumps(payload).encode(),
                )
                print(f"  ✅ Approved and published to {_settings.topic_actions}")
            elif choice == "n":
                _update_status(conn, item["incident_id"], "REJECTED")
                print("  ❌ Rejected.")
            else:
                print("  Skipped.")

    safe_flush(producer)


if __name__ == "__main__":
    run_approvals()
