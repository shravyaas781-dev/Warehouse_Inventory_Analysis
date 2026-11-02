-- sql/init.sql
-- Idempotent schema for the inventory streaming pipeline.
-- Applied automatically on first Docker start (via docker-entrypoint-initdb.d)
-- or manually via scripts/db-init.ps1 / scripts/db-native-setup.ps1.
--
-- All event-time columns use timestamptz.
-- ingest_ts = wall-clock write time (refreshed on every upsert), indexed.
-- Hypertables partition on the event-time column, 1-day chunks.
-- All writes use INSERT ... ON CONFLICT DO UPDATE (idempotent / replay-safe).

-- ─────────────────────────────────────────────────────────────────────────────
-- Enable extension (no-op if already enabled)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ─────────────────────────────────────────────────────────────────────────────
-- sku_catalog  (regular table, loaded once from the dataset)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS sku_catalog (
    sku         TEXT PRIMARY KEY,
    description TEXT NOT NULL DEFAULT ''
);

-- ─────────────────────────────────────────────────────────────────────────────
-- stock_levels  (hypertable — partitioned by ts, event time)
-- PK: (ts, warehouse_id, sku)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS stock_levels (
    ts           TIMESTAMPTZ     NOT NULL,
    warehouse_id TEXT            NOT NULL,
    sku          TEXT            NOT NULL,
    stock        DOUBLE PRECISION NOT NULL,
    ingest_ts    TIMESTAMPTZ     NOT NULL DEFAULT now(),
    PRIMARY KEY (ts, warehouse_id, sku)
);

SELECT create_hypertable(
    'stock_levels', 'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

CREATE INDEX IF NOT EXISTS idx_stock_levels_ingest ON stock_levels (ingest_ts DESC);
CREATE INDEX IF NOT EXISTS idx_stock_levels_wh_sku ON stock_levels (warehouse_id, sku, ts DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- window_metrics  (hypertable — partitioned by window_start, event time)
-- PK: (window_start, window_type, warehouse_id, sku)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS window_metrics (
    window_start TIMESTAMPTZ     NOT NULL,
    window_end   TIMESTAMPTZ     NOT NULL,
    window_type  TEXT            NOT NULL,   -- 'tumbling' | 'sliding'
    warehouse_id TEXT            NOT NULL,
    sku          TEXT            NOT NULL,
    inbound      BIGINT          NOT NULL DEFAULT 0,
    outbound     BIGINT          NOT NULL DEFAULT 0,
    event_count  BIGINT          NOT NULL DEFAULT 0,
    avg_demand   DOUBLE PRECISION NOT NULL DEFAULT 0,
    ingest_ts    TIMESTAMPTZ     NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, window_type, warehouse_id, sku)
);

SELECT create_hypertable(
    'window_metrics', 'window_start',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

CREATE INDEX IF NOT EXISTS idx_wm_ingest   ON window_metrics (ingest_ts DESC);
CREATE INDEX IF NOT EXISTS idx_wm_wh_sku   ON window_metrics (warehouse_id, sku, window_start DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- alerts  (hypertable — partitioned by ts, event time)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS alerts (
    ts           TIMESTAMPTZ NOT NULL,
    warehouse_id TEXT        NOT NULL,
    sku          TEXT        NOT NULL,
    alert_type   TEXT        NOT NULL,  -- LOW_STOCK | STOCKOUT_RISK | ABNORMAL_OUTFLOW | STALE_DATA
    severity     TEXT        NOT NULL,  -- info | warning | critical
    message      TEXT        NOT NULL DEFAULT '',
    ingest_ts    TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT create_hypertable(
    'alerts', 'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

CREATE INDEX IF NOT EXISTS idx_alerts_ingest   ON alerts (ingest_ts DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_wh_sku   ON alerts (warehouse_id, sku, ts DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_type     ON alerts (alert_type, ts DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- pipeline_metrics  (hypertable — processor health, partitioned by ts)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    ts              TIMESTAMPTZ NOT NULL,
    instance_id     TEXT        NOT NULL,
    partition       INTEGER     NOT NULL,
    consumer_lag    BIGINT      NOT NULL DEFAULT 0,
    events_per_sec  DOUBLE PRECISION NOT NULL DEFAULT 0,
    late_events     BIGINT      NOT NULL DEFAULT 0,
    dlq_count       BIGINT      NOT NULL DEFAULT 0,
    ingest_ts       TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT create_hypertable(
    'pipeline_metrics', 'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

CREATE INDEX IF NOT EXISTS idx_pm_instance ON pipeline_metrics (instance_id, ts DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- consumer_offsets  (regular table — atomic offset + result commits)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS consumer_offsets (
    group_id         TEXT    NOT NULL,
    topic            TEXT    NOT NULL,
    partition        INTEGER NOT NULL,
    committed_offset BIGINT  NOT NULL,
    PRIMARY KEY (group_id, topic, partition)
);

-- ─────────────────────────────────────────────────────────────────────────────
-- anomaly_scores  (hypertable — ML anomaly detection results)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS anomaly_scores (
    window_start   TIMESTAMPTZ NOT NULL,
    warehouse_id   TEXT        NOT NULL,
    sku            TEXT        NOT NULL,
    score          DOUBLE PRECISION NOT NULL,
    threshold      DOUBLE PRECISION NOT NULL,
    is_anomaly     BOOLEAN     NOT NULL,
    model_version  TEXT        NOT NULL,
    scored_at      TIMESTAMPTZ NOT NULL,
    ingest_ts      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, warehouse_id, sku, model_version)
);

SELECT create_hypertable(
    'anomaly_scores', 'window_start',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

CREATE INDEX IF NOT EXISTS idx_as_wh_sku  ON anomaly_scores (warehouse_id, sku, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_as_anomaly ON anomaly_scores (is_anomaly, window_start DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- demand_forecasts  (hypertable — per-horizon demand forecasts)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS demand_forecasts (
    made_at_window  TIMESTAMPTZ NOT NULL,
    horizon_windows INTEGER     NOT NULL,
    warehouse_id    TEXT        NOT NULL,
    sku             TEXT        NOT NULL,
    predicted_units DOUBLE PRECISION NOT NULL,
    model_version   TEXT        NOT NULL,
    ingest_ts       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (made_at_window, horizon_windows, warehouse_id, sku, model_version)
);

SELECT create_hypertable(
    'demand_forecasts', 'made_at_window',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

CREATE INDEX IF NOT EXISTS idx_df_wh_sku ON demand_forecasts (warehouse_id, sku, made_at_window DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- stockout_risk  (hypertable — bootstrapped stock-out risk)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS stockout_risk (
    ts               TIMESTAMPTZ NOT NULL,
    warehouse_id     TEXT        NOT NULL,
    sku              TEXT        NOT NULL,
    current_stock    INTEGER     NOT NULL,
    forecast_units   DOUBLE PRECISION NOT NULL,
    risk             DOUBLE PRECISION NOT NULL,
    horizon_windows  INTEGER     NOT NULL,
    model_version    TEXT        NOT NULL,
    ingest_ts        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ts, warehouse_id, sku, model_version)
);

SELECT create_hypertable(
    'stockout_risk', 'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

CREATE INDEX IF NOT EXISTS idx_sr_wh_sku  ON stockout_risk (warehouse_id, sku, ts DESC);
CREATE INDEX IF NOT EXISTS idx_sr_high    ON stockout_risk (risk DESC, ts DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- Agent tables (regular, not hypertables)
-- ─────────────────────────────────────────────────────────────────────────────

-- agent_incidents: one row per incident, updated by the orchestrator
CREATE TABLE IF NOT EXISTS agent_incidents (
    incident_id   TEXT        PRIMARY KEY,
    warehouse_id  TEXT        NOT NULL,
    sku           TEXT        NOT NULL,
    alert_summary TEXT        NOT NULL DEFAULT '',
    cause         TEXT        NOT NULL DEFAULT '',
    status        TEXT        NOT NULL DEFAULT 'OPEN',  -- OPEN|ESCALATED|REJECTED|PENDING_APPROVAL|ACTIONED
    proposal      JSONB,
    opened_at     TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_inc_status ON agent_incidents (status, opened_at DESC);
CREATE INDEX IF NOT EXISTS idx_inc_wh_sku ON agent_incidents (warehouse_id, sku, opened_at DESC);

-- agent_orders: one row per submitted replenishment / transfer action
CREATE TABLE IF NOT EXISTS agent_orders (
    action_id    UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    incident_id  TEXT        NOT NULL,
    warehouse_id TEXT        NOT NULL,
    sku          TEXT        NOT NULL,
    action_type  TEXT        NOT NULL,  -- REPLENISH_ORDER | TRANSFER_REQUEST
    quantity     INTEGER     NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'SUBMITTED',  -- SUBMITTED|IN_TRANSIT|ARRIVED|REJECTED
    eta          TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ao_wh_sku ON agent_orders (warehouse_id, sku, created_at DESC);

-- agent_memory: long-term lessons written by the Verifier
CREATE TABLE IF NOT EXISTS agent_memory (
    id                 SERIAL      PRIMARY KEY,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    key                TEXT        NOT NULL,   -- "{warehouse_id}:{sku}" or "{warehouse_id}:{category}"
    lesson             TEXT        NOT NULL,
    outcome            TEXT        NOT NULL,
    source_incident_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_mem_key ON agent_memory (key, created_at DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- Extend sku_catalog with fields required by tools.py
-- ─────────────────────────────────────────────────────────────────────────────
ALTER TABLE sku_catalog ADD COLUMN IF NOT EXISTS category         TEXT    NOT NULL DEFAULT '';
ALTER TABLE sku_catalog ADD COLUMN IF NOT EXISTS selling_price_inr DOUBLE PRECISION NOT NULL DEFAULT 0.0;
ALTER TABLE sku_catalog ADD COLUMN IF NOT EXISTS mrp_inr          DOUBLE PRECISION NOT NULL DEFAULT 0.0;

-- ─────────────────────────────────────────────────────────────────────────────
-- Add origin column to alerts table (RULE | ML)
-- ─────────────────────────────────────────────────────────────────────────────
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS origin TEXT NOT NULL DEFAULT 'RULE';

