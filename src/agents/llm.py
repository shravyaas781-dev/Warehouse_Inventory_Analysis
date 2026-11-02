"""
src/agents/llm.py
──────────────────
Provider-agnostic LLMClient with Groq as the default provider.

Supported providers: groq | openai_compat | ollama | anthropic | mock | cassette

AGENTS.md §6.3 — "LLM interface"

Usage:
    client = LLMClient.from_env()
    response = client.chat(messages=[...], tools=[...])
"""
from __future__ import annotations

import json
import os
import time
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.common.logging_setup import get_logger

log = get_logger(__name__)


# ──────────────────────────────────────────────────────────────────────────────
# Response dataclass
# ──────────────────────────────────────────────────────────────────────────────

class LLMResponse:
    def __init__(
        self,
        content:    str,
        tool_calls: list[dict[str, Any]] | None = None,
        tokens_in:  int = 0,
        tokens_out: int = 0,
        model:      str = "",
        latency_ms: float = 0.0,
    ) -> None:
        self.content    = content
        self.tool_calls = tool_calls or []
        self.tokens_in  = tokens_in
        self.tokens_out = tokens_out
        self.model      = model
        self.latency_ms = latency_ms


# ──────────────────────────────────────────────────────────────────────────────
# Base client
# ──────────────────────────────────────────────────────────────────────────────

class BaseLLMClient(ABC):
    @abstractmethod
    def chat(
        self,
        messages:        list[dict[str, Any]],
        tools:           list[dict[str, Any]] | None = None,
        response_schema: dict[str, Any] | None = None,
        temperature:     float = 0.0,
        max_tokens:      int = 1024,
    ) -> LLMResponse:
        ...


# ──────────────────────────────────────────────────────────────────────────────
# Groq / OpenAI-compatible provider
# ──────────────────────────────────────────────────────────────────────────────

class GroqClient(BaseLLMClient):
    """
    OpenAI-compatible client pointing at Groq's API.
    Uses the `openai` SDK with Groq's base_url.
    AGENTS.md §6.3 "Groq specifics"
    """

    def __init__(
        self,
        api_key:  str,
        model:    str,
        base_url: str = "https://api.groq.com/openai/v1",
        timeout:  float = 30.0,
    ) -> None:
        try:
            from openai import OpenAI  # type: ignore[import]
        except ImportError:
            raise ImportError("pip install openai to use GroqClient")
        self._client = OpenAI(api_key=api_key, base_url=base_url, timeout=timeout)
        self._model  = model

    def chat(
        self,
        messages:        list[dict[str, Any]],
        tools:           list[dict[str, Any]] | None = None,
        response_schema: dict[str, Any] | None = None,
        temperature:     float = 0.0,
        max_tokens:      int = 1024,
    ) -> LLMResponse:
        kwargs: dict[str, Any] = {
            "model":       self._model,
            "messages":    messages,
            "temperature": temperature,
            "max_tokens":  max_tokens,
        }
        if tools:
            kwargs["tools"]       = tools
            kwargs["tool_choice"] = "auto"

        t0 = time.perf_counter()
        try:
            resp = self._client.chat.completions.create(**kwargs)
        except Exception as exc:
            raise RuntimeError(f"LLM call failed: {exc}") from exc
        latency_ms = (time.perf_counter() - t0) * 1000

        choice = resp.choices[0]
        content = choice.message.content or ""
        tool_calls_raw = choice.message.tool_calls or []
        tool_calls = [
            {
                "id":       tc.id,
                "function": {"name": tc.function.name, "arguments": tc.function.arguments},
            }
            for tc in tool_calls_raw
        ]
        usage = resp.usage
        return LLMResponse(
            content=content,
            tool_calls=tool_calls,
            tokens_in=getattr(usage, "prompt_tokens", 0),
            tokens_out=getattr(usage, "completion_tokens", 0),
            model=resp.model,
            latency_ms=latency_ms,
        )


# ──────────────────────────────────────────────────────────────────────────────
# MockLLM — for tests and CI (no real API calls)
# ──────────────────────────────────────────────────────────────────────────────

class MockLLM(BaseLLMClient):
    """
    Deterministic mock that returns scripted responses.
    Use for all unit tests and CI — never make real LLM calls there.
    """

    def __init__(self, responses: list[dict[str, Any]] | None = None) -> None:
        self._responses = responses or []
        self._idx = 0

    def chat(self, messages, tools=None, response_schema=None,
             temperature=0.0, max_tokens=1024) -> LLMResponse:
        if self._idx < len(self._responses):
            r = self._responses[self._idx]
            self._idx += 1
        else:
            r = {"content": json.dumps({
                "cause": "UNKNOWN", "confidence": 0.5,
                "proposals": [], "rationale": "mock response",
            })}
        return LLMResponse(
            content=r.get("content", ""),
            tool_calls=r.get("tool_calls", []),
            tokens_in=r.get("tokens_in", 10),
            tokens_out=r.get("tokens_out", 50),
            model="mock",
            latency_ms=1.0,
        )


# ──────────────────────────────────────────────────────────────────────────────
# CassetteLLM — record/replay for deterministic demos and CI
# ──────────────────────────────────────────────────────────────────────────────

class CassetteLLM(BaseLLMClient):
    """
    Record responses to a JSONL cassette file on first run, then replay.
    Cassettes live in tests/cassettes/ and are committed (no secrets).
    """

    def __init__(self, cassette_path: str | Path, inner: BaseLLMClient | None = None) -> None:
        self._path   = Path(cassette_path)
        self._inner  = inner
        self._tape:  list[dict[str, Any]] = []
        self._idx    = 0
        if self._path.exists():
            with self._path.open() as f:
                self._tape = [json.loads(l) for l in f if l.strip()]

    def chat(self, messages, tools=None, response_schema=None,
             temperature=0.0, max_tokens=1024) -> LLMResponse:
        if self._idx < len(self._tape):
            r = self._tape[self._idx]
            self._idx += 1
            return LLMResponse(**r)
        # Record mode
        if self._inner is None:
            raise RuntimeError("CassetteLLM: cassette exhausted and no inner client to record from")
        resp = self._inner.chat(messages, tools, response_schema, temperature, max_tokens)
        entry = {
            "content": resp.content, "tool_calls": resp.tool_calls,
            "tokens_in": resp.tokens_in, "tokens_out": resp.tokens_out,
            "model": resp.model, "latency_ms": resp.latency_ms,
        }
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with self._path.open("a") as f:
            f.write(json.dumps(entry) + "\n")
        self._tape.append(entry)
        self._idx += 1
        return resp


# ──────────────────────────────────────────────────────────────────────────────
# Factory
# ──────────────────────────────────────────────────────────────────────────────

class LLMClient:
    """Factory that builds the right client from environment variables."""

    @staticmethod
    def from_env(role: str = "default") -> BaseLLMClient:
        provider = os.environ.get("LLM_PROVIDER", "mock").lower()
        model_key = f"LLM_MODEL_{role.upper()}"
        model = os.environ.get(model_key) or os.environ.get("LLM_MODEL", "")
        timeout = float(os.environ.get("LLM_TIMEOUT_S", "30"))
        max_tokens = int(os.environ.get("LLM_MAX_TOKENS", "1024"))

        if provider == "mock":
            log.info("LLMClient: using MockLLM")
            return MockLLM()

        if provider == "groq":
            key = os.environ.get("GROQ_API_KEY", "")
            if not key:
                raise ValueError("GROQ_API_KEY not set in environment")
            if not model:
                model = "llama-3.3-70b-versatile"
            log.info("LLMClient: Groq", model=model, role=role)
            return GroqClient(api_key=key, model=model, timeout=timeout)

        if provider == "openai_compat":
            base_url = os.environ.get("LLM_BASE_URL", "")
            key      = os.environ.get("OPENAI_API_KEY", "")
            return GroqClient(api_key=key, model=model, base_url=base_url, timeout=timeout)

        raise ValueError(f"Unknown LLM_PROVIDER: {provider}")
