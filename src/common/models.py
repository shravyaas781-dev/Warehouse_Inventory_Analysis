"""
src/common/models.py
─────────────────────
Pydantic v2 models for every message type in the pipeline.

  InventoryEvent  – published to inventory-events topic (Avro)
  Alert           – published to inventory-alerts topic (JSON)
  FeatureMessage  – published to inventory-features topic (JSON)
  DLQEnvelope     – wraps a bad message sent to inventory-dlq

All models use strict JSON serialisation (datetime → ISO-8601 UTC string).
Message key = "{warehouse_id}:{sku}" — never publish without a key.

Schema source: AGENTS.md §5.1 and §6.2
"""
from __future__ import annotations

import zlib
from datetime import datetime, timezone
from enum import Enum
from typing import Literal, Optional
from uuid import UUID

from pydantic import BaseModel, Field, field_validator, model_validator


# ─────────────────────────────────────────────────────────────────────────────
# Enumerations  (AGENTS.md §5.1)
# ─────────────────────────────────────────────────────────────────────────────

class EventType(str, Enum):
    INBOUND    = "INBOUND"
    OUTBOUND   = "OUTBOUND"
    TRANSFER   = "TRANSFER"
    ADJUSTMENT = "ADJUSTMENT"
    DAMAGE     = "DAMAGE"


class EventSource(str, Enum):
    """Source of the event as it enters inventory-events (AGENTS.md §5.1)."""
    DATAGEN = "DATAGEN"   # OUTBOUND drawn from a Datagen tuple
    SHAPER  = "SHAPER"    # everything the shaper derives (opening, returns, replenishment, etc.)


class TransferDirection(str, Enum):
    IN  = "IN"
    OUT = "OUT"


class AlertType(str, Enum):
    LOW_STOCK        = "LOW_STOCK"
    STOCKOUT_RISK    = "STOCKOUT_RISK"
    ABNORMAL_OUTFLOW = "ABNORMAL_OUTFLOW"
    STALE_DATA       = "STALE_DATA"
    # ML alert types (origin = ML)
    ML_ANOMALY       = "ML_ANOMALY"
    ML_STOCKOUT_RISK = "ML_STOCKOUT_RISK"


class AlertSeverity(str, Enum):
    INFO     = "info"
    WARNING  = "warning"
    CRITICAL = "critical"


class AlertOrigin(str, Enum):
    RULE = "RULE"
    ML   = "ML"


# ─────────────────────────────────────────────────────────────────────────────
# InventoryEvent  (AGENTS.md §5.1)
# ─────────────────────────────────────────────────────────────────────────────

def _zone_from_sku(sku: str) -> str:
    """Default zone computation: Z{crc32(sku) % 8} using zlib.crc32 for stability."""
    return f"Z{zlib.crc32(sku.encode()) & 0xFFFFFFFF % 8}"


class InventoryEvent(BaseModel):
    """
    Published to the `inventory-events` topic as Avro (fastavro schemaless).
    Message key = f"{warehouse_id}:{sku}" — never publish without a key.

    Schema §5.1 (AGENTS.md).
    """
    event_id:     str      = Field(..., description="UUID string (uuid5 of run_id + sequence)")
    event_time:   datetime = Field(..., description="ISO-8601 UTC — scheduled emission time")
    warehouse_id: str      = Field(..., description="e.g. WH-BLR")
    city:         Optional[str] = Field(None, description="City the demand came from")
    channel:      Optional[str] = Field(None, description="Demand channel (Online, Offline, …)")
    sku:          str      = Field(..., description="Upper-case slug product code")
    event_type:   EventType
    quantity:     int      = Field(..., description="Positive except ADJUSTMENT (may be signed)")
    zone:         str      = Field(..., description="Z0-Z7 or RETURNS or OPENING or DOCK")
    source:       EventSource

    # TRANSFER only
    direction:    Optional[TransferDirection] = None
    transfer_id:  Optional[str]              = None

    @field_validator("sku")
    @classmethod
    def sku_uppercase(cls, v: str) -> str:
        return v.upper()

    @field_validator("event_time", mode="before")
    @classmethod
    def ensure_utc(cls, v: object) -> object:
        if isinstance(v, datetime) and v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v

    @model_validator(mode="after")
    def validate_quantity_and_transfer(self) -> "InventoryEvent":
        if self.event_type != EventType.ADJUSTMENT and self.quantity < 0:
            raise ValueError(
                f"quantity must be positive for {self.event_type}; "
                f"got {self.quantity}"
            )
        if self.event_type == EventType.TRANSFER:
            if self.direction is None or self.transfer_id is None:
                raise ValueError("TRANSFER events require direction and transfer_id")
        return self

    @property
    def kafka_key(self) -> str:
        """Message key that routes this event to a deterministic partition."""
        return f"{self.warehouse_id}:{self.sku}"

    @property
    def stock_delta(self) -> int:
        """Signed stock effect of this event on the owning (warehouse, sku) pair."""
        match self.event_type:
            case EventType.INBOUND:
                return +self.quantity
            case EventType.OUTBOUND | EventType.DAMAGE:
                return -self.quantity
            case EventType.ADJUSTMENT:
                return self.quantity   # already signed
            case EventType.TRANSFER:
                return +self.quantity if self.direction == TransferDirection.IN else -self.quantity
            case _:
                return 0

    def to_avro_dict(self) -> dict:
        """Convert to the dict format expected by fastavro schemaless_writer."""
        return {
            "event_id":     self.event_id,
            "event_time":   int(self.event_time.timestamp() * 1000),  # millis
            "warehouse_id": self.warehouse_id,
            "city":         self.city,
            "channel":      self.channel,
            "sku":          self.sku,
            "event_type":   self.event_type.value,
            "quantity":     self.quantity,
            "zone":         self.zone,
            "source":       self.source.value,
            "direction":    self.direction.value if self.direction else None,
            "transfer_id":  self.transfer_id,
        }

    def to_kafka_value(self) -> bytes:
        """JSON-encode for non-Avro usage (e.g. internal tools)."""
        return self.model_dump_json(exclude_none=False).encode()


# ─────────────────────────────────────────────────────────────────────────────
# FeatureMessage  (AGENTS.md §6.2)
# ─────────────────────────────────────────────────────────────────────────────

class FeatureMessage(BaseModel):
    """
    Published to `inventory-features` (JSON) when a tumbling window closes.
    One message per (warehouse_id, sku) per closed window.
    Message key = f"{warehouse_id}:{sku}".
    """
    window_start:         datetime
    window_end:           datetime
    warehouse_id:         str
    sku:                  str
    outbound_units:       int
    inbound_units:        int
    return_units:         int
    writeoff_units:       int
    event_count:          int
    stock_end:            int
    ema_demand:           float
    days_of_cover:        float
    sliding_avg_outbound: float
    lags_outbound:        list[int]   # previous 6 windows, most recent first
    sim_weekday:          int         # 0 = Monday … 6 = Sunday

    @field_validator("window_start", "window_end", mode="before")
    @classmethod
    def ensure_utc(cls, v: object) -> object:
        if isinstance(v, datetime) and v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v

    @property
    def kafka_key(self) -> str:
        return f"{self.warehouse_id}:{self.sku}"

    def to_kafka_value(self) -> bytes:
        return self.model_dump_json().encode()


# ─────────────────────────────────────────────────────────────────────────────
# Alert  (AGENTS.md §6)
# ─────────────────────────────────────────────────────────────────────────────

class Alert(BaseModel):
    """
    Published to `inventory-alerts` topic (JSON).
    Message key = sku.
    Written to `alerts` table with origin = RULE or ML.
    """
    ts:           datetime
    warehouse_id: str
    sku:          str
    alert_type:   AlertType
    origin:       AlertOrigin = AlertOrigin.RULE
    severity:     AlertSeverity
    message:      str = ""

    @field_validator("ts", mode="before")
    @classmethod
    def ensure_utc(cls, v: object) -> object:
        if isinstance(v, datetime) and v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v

    def to_kafka_value(self) -> bytes:
        return self.model_dump_json().encode()


# ─────────────────────────────────────────────────────────────────────────────
# DLQEnvelope  (AGENTS.md §5.2)
# ─────────────────────────────────────────────────────────────────────────────

class DLQEnvelope(BaseModel):
    """
    Wraps a bad/late message sent to `inventory-dlq`.
    Original bytes + error metadata live in Kafka message headers.
    The value field carries the raw original bytes as a UTF-8 string.
    """
    raw_value:        str
    error:            str
    source_topic:     str
    source_partition: int
    source_offset:    int
    received_at:      datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    def to_kafka_value(self) -> bytes:
        return self.model_dump_json().encode()

    def to_headers(self) -> list[tuple[str, bytes]]:
        return [
            ("x-error",            self.error.encode()),
            ("x-source-topic",     self.source_topic.encode()),
            ("x-source-partition", str(self.source_partition).encode()),
            ("x-source-offset",    str(self.source_offset).encode()),
        ]
