"""
src/agents/orchestrator.py
───────────────────────────
Agent orchestrator: triage → plan → critic → guardrails → human approval → executor.

Architecture (AGENTS.md §6.3):
  inventory-alerts → orchestrator
    ├─ Triage (structured call):  warehouse_id, sku, cause, confidence, proposals
    ├─ Critic (structured call):  approve/reject each proposal + rationale
    ├─ Guardrails (deterministic): final safety gate
    ├─ Human approval (if cost > AUTO_APPROVE_LIMIT_INR)
    └─ Executor:  publish to inventory-actions
        └─ Verifier (after VERIFY_AFTER_DAYS): write lesson to agent_memory

Two modes (AGENTS.md §6.3):
  lean: single structured call with all roles merged (default, free-tier friendly)
  full: separate triage + critic calls

CLI:
  python -m src.agents.orchestrator
"""
from __future__ import annotations

import json
import os
import signal
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
import yaml

from config.settings import settings as _settings
from src.agents.guardrails import GuardrailEngine
from src.agents.llm import LLMClient, LLMResponse
from src.agents.memory import LessonStore
from src.agents.tools import TOOL_SCHEMAS, WRITE_TOOL_SCHEMAS, get_stock, get_alert_context
from src.agents.usage import RateLimiter, TokenLedger
from src.common.kafka_utils import make_consumer, make_producer, safe_flush
from src.common.logging_setup import get_logger, setup_logging
from src.common.models import Alert

log = get_logger(__name__)
_running = True


def _handle_signal(sig, frame) -> None:
    global _running
    _running = False


# ──────────────────────────────────────────────────────────────────────────────
# Prompts (versioned; committed to prompts/)
# ──────────────────────────────────────────────────────────────────────────────

_PROMPT_DIR = Path("prompts")


def _load_prompt(name: str) -> str:
    path = _PROMPT_DIR / f"{name}.txt"
    if path.exists():
        return path.read_text(encoding="utf-8").strip()
    return ""  # fallback: let the caller embed the system prompt inline


def _system_prompt(role: str, memory_snippets: list[dict]) -> str:
    base = _load_prompt(f"system_{role}") or (
        "You are an inventory management AI agent.\n"
        "You reason carefully about warehouse stock levels and propose concrete actions.\n"
        "Return structured JSON only. Do not speculate beyond the data provided."
    )
    if memory_snippets:
        lessons = "\n".join(f"- {m['lesson']} (outcome: {m['outcome']})" for m in memory_snippets)
        base += f"\n\nPast lessons:\n{lessons}"
    return base


# ──────────────────────────────────────────────────────────────────────────────
# Incident grouping
# ──────────────────────────────────────────────────────────────────────────────

class Incident:
    def __init__(self, warehouse_id: str, sku: str, first_alert: Alert) -> None:
        self.incident_id  = str(uuid.uuid4())
        self.warehouse_id = warehouse_id
        self.sku          = sku
        self.alerts:    list[Alert] = [first_alert]
        self.opened_at  = datetime.now(timezone.utc)
        self.closed     = False
        self.proposals: list[dict] = []
        self.outcome:   str | None = None

    def add_alert(self, alert: Alert) -> None:
        self.alerts.append(alert)

    def alert_summary(self) -> str:
        return "; ".join(f"{a.alert_type.value}({a.severity.value})" for a in self.alerts)


# ──────────────────────────────────────────────────────────────────────────────
# Lean orchestrator (one structured LLM call per incident)
# ──────────────────────────────────────────────────────────────────────────────

class LeanOrchestrator:
    """
    Lean mode: single structured JSON call that merges triage + plan + critic.
    Designed for the Groq free tier (single RPM, single call per incident).
    AGENTS.md §6.3 "Lean mode"
    """

    def __init__(
        self,
        llm:        Any,    # BaseLLMClient
        guardrails: GuardrailEngine,
        ledger:     TokenLedger,
        rate_limiter: RateLimiter | None,
        conn:       psycopg.Connection,
        producer:   Any,
        memory:     LessonStore,
        dry_run:    bool = False,
    ) -> None:
        self._llm     = llm
        self._gr      = guardrails
        self._ledger  = ledger
        self._rl      = rate_limiter
        self._conn    = conn
        self._prod    = producer
        self._memory  = memory
        self._dry_run = dry_run

    def handle(self, incident: Incident) -> None:
        wh  = incident.warehouse_id
        sku = incident.sku

        # Gather context (read-only tools)
        stock_info  = get_stock({"warehouse_id": wh, "sku": sku}, self._conn)
        alert_hist  = get_alert_context({"warehouse_id": wh, "sku": sku, "limit": 6}, self._conn)
        mem_key     = f"{wh}:{sku}"
        lessons     = self._memory.retrieve(mem_key)

        context_json = json.dumps({
            "warehouse_id":  wh,
            "sku":           sku,
            "current_stock": stock_info.get("stock"),
            "alert_history": alert_hist,
            "active_alerts": incident.alert_summary(),
        }, indent=2)

        messages = [
            {"role": "system",  "content": _system_prompt("lean", lessons)},
            {"role": "user",    "content": (
                "Triage this inventory incident. "
                "Return JSON with keys: cause, confidence (0-1), proposals "
                "(list of {action_type, quantity, rationale}), critic_verdict (approve/reject/escalate).\n\n"
                f"Context:\n{context_json}"
            )},
        ]

        estimated_tokens = 800
        if self._rl:
            self._rl.wait_for_capacity(estimated_tokens)

        try:
            resp: LLMResponse = self._llm.chat(messages, max_tokens=600, temperature=0.0)
        except Exception as exc:
            log.error("LLM call failed", incident=incident.incident_id, error=str(exc))
            return

        self._ledger.record(resp.tokens_in, resp.tokens_out, resp.model, "lean")
        if self._rl:
            self._rl.correct_estimate(resp.tokens_in, resp.tokens_out)

        # Parse response
        try:
            result = json.loads(resp.content)
        except Exception:
            log.warning("LLM returned non-JSON", incident=incident.incident_id,
                        content=resp.content[:200])
            return

        cause      = result.get("cause", "UNKNOWN")
        confidence = float(result.get("confidence", 0.0))
        proposals  = result.get("proposals", [])
        verdict    = result.get("critic_verdict", "escalate")

        log.info("triage result", incident=incident.incident_id,
                 cause=cause, confidence=confidence, verdict=verdict,
                 n_proposals=len(proposals))

        if verdict == "escalate" or confidence < 0.5:
            log.info("incident escalated", incident=incident.incident_id, cause=cause)
            _write_incident_db(self._conn, incident, status="ESCALATED", cause=cause)
            return

        if verdict != "approve":
            log.info("critic rejected incident", incident=incident.incident_id)
            _write_incident_db(self._conn, incident, status="REJECTED", cause=cause)
            return

        # Run guardrails and (if approved) publish to inventory-actions
        for proposal in proposals:
            action_type = proposal.get("action_type", "REPLENISH_ORDER")
            quantity    = int(proposal.get("quantity", 0))
            rationale   = proposal.get("rationale", "")

            gr_result = self._gr.check_proposal(
                action_type=action_type,
                warehouse_id=wh, sku=sku,
                quantity=quantity,
                selling_price=0.0,  # TODO: load from catalog
                order_up_to=max(1, quantity),
                confidence=confidence,
                current_sim_day=0.0,
            )
            if not gr_result.allowed:
                log.info("guardrail blocked proposal", violation=gr_result.violation,
                         reason=gr_result.reason)
                continue

            if self._gr.needs_human_approval(quantity, 0.0):
                log.info("human approval required", quantity=quantity,
                         incident=incident.incident_id)
                _write_incident_db(self._conn, incident, status="PENDING_APPROVAL",
                                   cause=cause, proposal=proposal)
                continue

            if not self._dry_run:
                _publish_action(self._prod, wh, sku, action_type, quantity, rationale,
                                incident.incident_id)
                _write_incident_db(self._conn, incident, status="ACTIONED", cause=cause,
                                   proposal=proposal)
                self._gr.record_action(wh, sku, 0.0, 0.0)
                log.info("action published", action_type=action_type, quantity=quantity,
                         incident=incident.incident_id)
            else:
                log.info("[DRY RUN] would publish action", action_type=action_type,
                         quantity=quantity)


# ──────────────────────────────────────────────────────────────────────────────
# DB helpers
# ──────────────────────────────────────────────────────────────────────────────

def _write_incident_db(conn, incident: Incident, status: str,
                       cause: str = "", proposal: dict | None = None) -> None:
    sql = """
        INSERT INTO agent_incidents
            (incident_id, warehouse_id, sku, alert_summary, cause, status, proposal, opened_at, updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,now())
        ON CONFLICT (incident_id) DO UPDATE SET
            status=EXCLUDED.status, proposal=EXCLUDED.proposal, updated_at=now()
    """
    with conn.cursor() as cur:
        cur.execute(sql, (
            incident.incident_id, incident.warehouse_id, incident.sku,
            incident.alert_summary(), cause, status,
            json.dumps(proposal) if proposal else None,
            incident.opened_at,
        ))
    conn.commit()


def _publish_action(producer, warehouse_id: str, sku: str, action_type: str,
                    quantity: int, rationale: str, incident_id: str) -> None:
    payload = {
        "action_id":    str(uuid.uuid4()),
        "incident_id":  incident_id,
        "warehouse_id": warehouse_id,
        "sku":          sku,
        "action_type":  action_type,
        "quantity":     quantity,
        "rationale":    rationale,
        "ts":           datetime.now(timezone.utc).isoformat(),
    }
    producer.produce(
        topic=_settings.topic_actions,
        key=f"{warehouse_id}:{sku}".encode(),
        value=json.dumps(payload).encode(),
    )
    producer.poll(0)


# ──────────────────────────────────────────────────────────────────────────────
# Main loop
# ──────────────────────────────────────────────────────────────────────────────

def run_orchestrator() -> None:
    setup_logging("INFO")
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    if not _settings.agents_enabled:
        log.info("AGENTS_ENABLED=false — orchestrator not starting")
        return

    # Load agents.yaml
    with open("config/agents.yaml") as f:
        agents_cfg = yaml.safe_load(f)

    llm         = LLMClient.from_env(role="orchestrator")
    ledger      = TokenLedger()
    guardrails  = GuardrailEngine()
    rate_limiter = RateLimiter(
        rpm=int(os.environ.get("LLM_RPM", "30")),
        tpm=int(os.environ.get("LLM_TPM", "6000")),
        rpd=int(os.environ.get("LLM_RPD", "1000")),
        tpd=int(os.environ.get("LLM_TPD", "50000")),
        ledger=ledger,
    )

    consumer = make_consumer(
        group_id=_settings.group_agent,
        topics=[_settings.topic_alerts],
        auto_offset_reset="latest",
    )
    producer = make_producer()

    incident_window_s = float(agents_cfg.get("orchestrator", {}).get("incident_window_seconds", 30))
    open_incidents: dict[str, Incident] = {}  # key: "wh:sku"

    with psycopg.connect(_settings.database_url, autocommit=False) as conn:
        memory    = LessonStore(conn, max_items=5)
        orchestrator = LeanOrchestrator(
            llm=llm, guardrails=guardrails, ledger=ledger,
            rate_limiter=rate_limiter, conn=conn, producer=producer,
            memory=memory, dry_run=guardrails.is_dry_run(),
        )

        log.info("orchestrator started", mode="lean")

        try:
            while _running:
                msg = consumer.poll(0.5)
                if msg is not None and not msg.error():
                    try:
                        alert_dict = json.loads(msg.value())
                        alert = Alert(**alert_dict)
                        key   = f"{alert.warehouse_id}:{alert.sku}"

                        if key in open_incidents:
                            open_incidents[key].add_alert(alert)
                        else:
                            open_incidents[key] = Incident(alert.warehouse_id, alert.sku, alert)

                        consumer.commit(asynchronous=False)
                    except Exception as exc:
                        log.warning("bad alert message", error=str(exc))

                # Flush incidents whose window has expired
                now = datetime.now(timezone.utc)
                for key, incident in list(open_incidents.items()):
                    age = (now - incident.opened_at).total_seconds()
                    if age >= incident_window_s and not incident.closed:
                        incident.closed = True
                        log.info("handling incident", key=key,
                                 n_alerts=len(incident.alerts))
                        orchestrator.handle(incident)
                        del open_incidents[key]

        finally:
            consumer.close()
            safe_flush(producer)
            log.info("orchestrator stopped")


if __name__ == "__main__":
    run_orchestrator()
