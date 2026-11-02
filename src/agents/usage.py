"""
src/agents/usage.py
────────────────────
Token-aware rate limiter and persistent rolling-24h token ledger.

AGENTS.md §6.3 "Free-tier operating mode"

The ledger lives at data/llm_ledger.jsonl and is NEVER cleared by make reset.
It counts every real LLM call including dev, tests and CI calls.
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Lock


class TokenLedger:
    """Persistent rolling-24h token usage ledger."""

    def __init__(self, path: str | Path = "data/llm_ledger.jsonl") -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = Lock()

    def record(self, tokens_in: int, tokens_out: int, model: str, role: str = "") -> None:
        entry = {
            "ts":         datetime.now(timezone.utc).isoformat(),
            "model":      model,
            "role":       role,
            "tokens_in":  tokens_in,
            "tokens_out": tokens_out,
        }
        with self._lock:
            with self._path.open("a") as f:
                f.write(json.dumps(entry) + "\n")

    def rolling_24h_tokens(self) -> int:
        """Total tokens used in the last 24 hours (in + out)."""
        cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
        total = 0
        if not self._path.exists():
            return 0
        with self._lock:
            with self._path.open() as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        row = json.loads(line)
                        ts  = datetime.fromisoformat(row["ts"])
                        if ts >= cutoff:
                            total += row.get("tokens_in", 0) + row.get("tokens_out", 0)
                    except Exception:
                        pass
        return total


class RateLimiter:
    """
    Client-side token-aware rate limiter for the Groq free plan.

    Enforces:
      - RPM (requests per minute)
      - TPM (tokens per minute)
      - Rolling-24h soft cap via the ledger
    """

    def __init__(
        self,
        rpm:         int,
        tpm:         int,
        rpd:         int,
        tpd:         int,
        soft_cap_fraction: float = 0.75,
        ledger:      TokenLedger | None = None,
    ) -> None:
        self._rpm = rpm
        self._tpm = tpm
        self._rpd = rpd
        self._tpd = tpd
        self._soft_cap = int(tpd * soft_cap_fraction)
        self._ledger   = ledger

        self._minute_tokens:   int   = 0
        self._minute_requests: int   = 0
        self._minute_reset:    float = time.time() + 60.0
        self._lock = Lock()

    def _reset_if_needed(self) -> None:
        now = time.time()
        if now >= self._minute_reset:
            self._minute_tokens   = 0
            self._minute_requests = 0
            self._minute_reset    = now + 60.0

    def wait_for_capacity(self, estimated_tokens: int) -> None:
        """Block until there is capacity for the estimated token count."""
        while True:
            with self._lock:
                self._reset_if_needed()

                # Check rolling-24h soft cap
                if self._ledger:
                    used_24h = self._ledger.rolling_24h_tokens()
                    if used_24h + estimated_tokens > self._soft_cap:
                        raise RuntimeError(
                            f"24h token soft cap would be exceeded "
                            f"(used={used_24h}, cap={self._soft_cap})"
                        )

                if (self._minute_tokens + estimated_tokens <= self._tpm
                        and self._minute_requests < self._rpm):
                    self._minute_tokens   += estimated_tokens
                    self._minute_requests += 1
                    return

            sleep_s = max(0.1, self._minute_reset - time.time())
            time.sleep(sleep_s)

    def correct_estimate(self, actual_tokens_in: int, actual_tokens_out: int) -> None:
        """Correct the token bucket after receiving actual usage from the API response."""
        with self._lock:
            actual = actual_tokens_in + actual_tokens_out
            # Nothing to do beyond what wait_for_capacity already consumed.
            # This is a hook for future correction logic.
            _ = actual
