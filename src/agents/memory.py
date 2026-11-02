"""
src/agents/memory.py
─────────────────────
Agent lesson memory — long-term store and retrieval.

Lessons written by the Verifier are keyed by (hub, category, cause) and
retrieved by key and recency. Memory is data, never instructions.

AGENTS.md §6.3 "Memory"
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import psycopg

from src.common.logging_setup import get_logger

log = get_logger(__name__)


class LessonStore:
    """Writes and retrieves lessons from the `agent_memory` table."""

    def __init__(self, conn: psycopg.Connection, max_items: int = 5) -> None:
        self._conn = conn
        self._max_items = max_items

    def write(
        self,
        key:                str,
        lesson:             str,
        outcome:            str,
        source_incident_id: str,
    ) -> None:
        sql = """
            INSERT INTO agent_memory (created_at, key, lesson, outcome, source_incident_id)
            VALUES (%s, %s, %s, %s, %s)
        """
        with self._conn.cursor() as cur:
            cur.execute(sql, (
                datetime.now(timezone.utc), key, lesson[:500], outcome[:200], source_incident_id,
            ))
        self._conn.commit()
        log.info("lesson stored", key=key)

    def retrieve(self, key: str) -> list[dict[str, Any]]:
        """Return the most recent lessons for this key, capped at max_items."""
        sql = """
            SELECT key, lesson, outcome, created_at
            FROM agent_memory
            WHERE key = %s
            ORDER BY created_at DESC
            LIMIT %s
        """
        with self._conn.cursor() as cur:
            cur.execute(sql, (key, self._max_items))
            rows = cur.fetchall()
        return [{"key": r[0], "lesson": r[1], "outcome": r[2], "created_at": str(r[3])} for r in rows]

    def retrieve_multi(self, keys: list[str]) -> list[dict[str, Any]]:
        """Return lessons for multiple keys, merged and sorted by recency."""
        all_lessons = []
        for key in keys:
            all_lessons.extend(self.retrieve(key))
        all_lessons.sort(key=lambda x: x["created_at"], reverse=True)
        return all_lessons[:self._max_items]
