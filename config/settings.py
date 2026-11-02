"""
config/settings.py
──────────────────
Central configuration: every env var used by the pipeline is read here with
a documented default.  No hard-coded hosts, ports, or credentials anywhere else.

Usage:
    from config.settings import settings
    print(settings.bootstrap_servers)
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from dotenv import load_dotenv  # python-dotenv

# Load .env from the repository root (two levels up from this file)
_repo_root = Path(__file__).resolve().parent.parent
load_dotenv(_repo_root / ".env", override=False)


def _env(key: str, default: str) -> str:
    return os.environ.get(key, default)


def _env_int(key: str, default: int) -> int:
    return int(os.environ.get(key, str(default)))


def _env_float(key: str, default: float) -> float:
    return float(os.environ.get(key, str(default)))


def _env_bool(key: str, default: bool) -> bool:
    val = os.environ.get(key, str(default)).lower()
    return val in ("1", "true", "yes")


class Settings:
    # ── Kafka ──────────────────────────────────────────────────────────────────
    kafka_home: str      = _env("KAFKA_HOME", r"C:\kafka")
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9094,localhost:9096")

    @property
    def bootstrap_servers(self) -> str:
        """Alias used by Kafka client factories (matches confluent-kafka convention)."""
        return self.kafka_bootstrap

    # Topics
    topic_events:      str = "inventory-events"
    topic_features:    str = "inventory-features"
    topic_alerts:      str = "inventory-alerts"
    topic_dlq:         str = "inventory-dlq"
    topic_actions:     str = "inventory-actions"
    topic_action_acks: str = "inventory-action-acks"
    topic_gen_retail:  str = "gen-retail"
    topic_gen_bulk:    str = "gen-bulk"
    topic_gen_festive: str = "gen-festive"

    # Consumer group IDs
    group_shaper:    str = _env("GROUP_SHAPER",    "shaper")
    group_processor: str = _env("GROUP_PROCESSOR", "processor")
    group_ml_scorer: str = _env("GROUP_ML_SCORER", "ml-scorer")
    group_agent:     str = _env("GROUP_AGENT",     "agent-orchestrator")
    group_audit:     str = _env("GROUP_AUDIT",     "audit-logger")

    # ── Database ───────────────────────────────────────────────────────────────
    db_host:     str = _env("DB_HOST",     "localhost")
    db_port:     int = _env_int("DB_PORT", 5432)
    db_name:     str = _env("DB_NAME",     "inventory")
    db_user:     str = _env("DB_USER",     "inventory")
    db_password: str = _env("DB_PASSWORD", "inventorydev")

    @property
    def db_dsn(self) -> str:
        return (
            f"host={self.db_host} port={self.db_port} "
            f"dbname={self.db_name} user={self.db_user} "
            f"password={self.db_password}"
        )

    @property
    def database_url(self) -> str:
        """psycopg connection string (alias used by ML and agent modules)."""
        return self.db_dsn

    # ── Grafana ────────────────────────────────────────────────────────────────
    grafana_port: int = _env_int("GRAFANA_PORT", 3000)

    # ── Deployment ─────────────────────────────────────────────────────────────
    deploy_mode: Literal["native", "docker"] = _env("DEPLOY_MODE", "native")  # type: ignore[assignment]

    # ── Shaper / producer ──────────────────────────────────────────────────────
    sim_day_seconds:  int   = _env_int("SIM_DAY_SECONDS",  60)    # 1 sim-day = 60 real seconds [ASSUMPTION]
    target_rate:      float = _env_float("TARGET_RATE",    50.0)  # events/second
    active_skus:      int   = _env_int("ACTIVE_SKUS",      200)
    seed:             int   = _env_int("SEED",             42)

    # Legacy speedup / time_mode (kept for backwards compatibility)
    speedup:          float = _env_float("SPEEDUP", 600.0)
    time_mode:        str   = _env("TIME_MODE", "rebased")
    top_skus:         int   = _env_int("TOP_SKUS", 500)
    max_gap_seconds:  float = _env_float("MAX_GAP_SECONDS", 1.0)
    warehouses:       list[str] = _env("WAREHOUSES", "WH-01,WH-02,WH-03").split(",")
    warehouse_strategy: str  = _env("WAREHOUSE_STRATEGY", "hash")

    # ── Replenishment ──────────────────────────────────────────────────────────
    opening_days_cover:  float = _env_float("OPENING_DAYS_COVER", 15.0)  # [ASSUMPTION]
    min_opening:         int   = _env_int("MIN_OPENING", 20)
    safety_factor:       float = _env_float("SAFETY_FACTOR", 1.2)         # [ASSUMPTION]
    lead_time_days_min:  int   = _env_int("LEAD_TIME_DAYS_MIN", 2)        # [ASSUMPTION]
    lead_time_days_max:  int   = _env_int("LEAD_TIME_DAYS_MAX", 7)        # [ASSUMPTION]
    transfer_prob:       float = _env_float("TRANSFER_PROB", 0.2)
    adjust_rate:         float = _env_float("ADJUST_RATE", 0.0)
    damage_rate:         float = _env_float("DAMAGE_RATE", 0.0)

    # ── Fault injection ────────────────────────────────────────────────────────
    dup_rate:       float = _env_float("DUP_RATE", 0.01)
    late_rate:      float = _env_float("LATE_RATE", 0.01)
    malformed_rate: float = _env_float("MALFORMED_RATE", 0.002)
    burst_factor:   float = _env_float("BURST_FACTOR", 1.0)

    # ── Processing windows ─────────────────────────────────────────────────────
    window_preset:           str   = _env("WINDOW_PRESET", "live")
    watermark_seconds:       int   = _env_int("WATERMARK_SECONDS", 120)
    tumbling_window_seconds: int   = _env_int("TUMBLING_WINDOW_SECONDS", 60)
    sliding_window_seconds:  int   = _env_int("SLIDING_WINDOW_SECONDS", 300)
    slide_seconds:           int   = _env_int("SLIDE_SECONDS", 60)
    idle_flush_seconds:      int   = _env_int("IDLE_FLUSH_SECONDS", 30)
    ema_alpha:               float = _env_float("EMA_ALPHA", 0.3)

    # ── ML ─────────────────────────────────────────────────────────────────────
    ml_enabled:              bool  = _env_bool("ML_ENABLED", True)
    anomaly_fpr_target:      float = _env_float("ANOMALY_FPR_TARGET", 0.01)
    forecast_max_horizon:    int   = _env_int("FORECAST_MAX_HORIZON", 5)
    risk_alert_threshold:    float = _env_float("RISK_ALERT_THRESHOLD", 0.8)
    warmup_windows:          int   = _env_int("WARMUP_WINDOWS", 6)

    # ── Agents ─────────────────────────────────────────────────────────────────
    agents_enabled:          bool  = _env_bool("AGENTS_ENABLED", False)
    llm_provider:            str   = _env("LLM_PROVIDER", "mock")

    # ── Data paths ─────────────────────────────────────────────────────────────
    data_dir:      Path = _repo_root / "data"
    raw_csv:       Path = _repo_root / "data" / "raw" / "online_retail_ii.csv"
    truth_dir:     Path = _repo_root / "data" / "truth"
    docs_eda_dir:  Path = _repo_root / "docs" / "eda"
    ml_dir:        Path = _repo_root / "data" / "ml"

    @property
    def seconds_per_data_day(self) -> float:
        """Seconds of real time per simulated day (for days-of-cover calculation)."""
        return float(self.sim_day_seconds)


settings = Settings()
