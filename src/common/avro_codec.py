"""
src/common/avro_codec.py
─────────────────────────
Avro encode / decode for `inventory-events` using fastavro (schemaless).

No Schema Registry — the schema fingerprint is sent as a Kafka message header
`x-schema-fp` so consumers can detect mismatches and route bad messages to
the DLQ without trying to deserialise them.

Fingerprint = first 16 hex chars of SHA-256 of the canonical schema JSON
(keys sorted, no whitespace).

Public API
──────────
  SCHEMA_FP   : str   — the fingerprint of the compiled schema
  encode(event_dict) -> bytes
  decode(raw_bytes) -> dict        # raises AvroDecodeError on bad bytes
  make_fp_header() -> list[tuple]  # [("x-schema-fp", b"<fp>")]
  check_fp(headers) -> bool        # True if header matches SCHEMA_FP
"""
from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
from typing import Any

import fastavro

# ──────────────────────────────────────────────────────────────────────────────
# Load and compile the canonical schema
# ──────────────────────────────────────────────────────────────────────────────

_SCHEMA_PATH = Path(__file__).resolve().parents[2] / "schemas" / "inventory_event.avsc"

with _SCHEMA_PATH.open("r", encoding="utf-8") as _f:
    _SCHEMA_DICT: dict[str, Any] = json.load(_f)

_PARSED_SCHEMA = fastavro.parse_schema(_SCHEMA_DICT)


def _canonical_fp(schema_dict: dict[str, Any]) -> str:
    """SHA-256 of canonical (sorted-keys, no-whitespace) JSON, first 16 hex chars."""
    canonical = json.dumps(schema_dict, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return digest[:16]


SCHEMA_FP: str = _canonical_fp(_SCHEMA_DICT)


# ──────────────────────────────────────────────────────────────────────────────
# Exceptions
# ──────────────────────────────────────────────────────────────────────────────

class AvroDecodeError(Exception):
    """Raised when fastavro cannot deserialise the given bytes."""


class FingerprintMismatch(Exception):
    """Raised when the `x-schema-fp` header does not match our compiled schema."""


# ──────────────────────────────────────────────────────────────────────────────
# Encode / Decode
# ──────────────────────────────────────────────────────────────────────────────

def encode(event_dict: dict[str, Any]) -> bytes:
    """
    Serialise an event dict to schemaless Avro bytes.

    The caller is responsible for adding the `x-schema-fp` header via
    `make_fp_header()`.
    """
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, _PARSED_SCHEMA, event_dict)
    return buf.getvalue()


def decode(raw_bytes: bytes) -> dict[str, Any]:
    """
    Deserialise schemaless Avro bytes to a dict.

    Raises:
        AvroDecodeError: if fastavro cannot read the bytes.
    """
    buf = io.BytesIO(raw_bytes)
    try:
        return fastavro.schemaless_reader(buf, _PARSED_SCHEMA)
    except Exception as exc:
        raise AvroDecodeError(f"fastavro decode failed: {exc}") from exc


# ──────────────────────────────────────────────────────────────────────────────
# Header helpers
# ──────────────────────────────────────────────────────────────────────────────

def make_fp_header() -> list[tuple[str, bytes]]:
    """Return the `x-schema-fp` Kafka message header as a list of tuples."""
    return [("x-schema-fp", SCHEMA_FP.encode("ascii"))]


def check_fp(headers: list[tuple[str, bytes]] | None) -> bool:
    """
    Return True if `headers` contains `x-schema-fp` matching our SCHEMA_FP.
    Returns False if the header is missing or does not match.
    """
    if not headers:
        return False
    for key, val in headers:
        if key == "x-schema-fp":
            return val.decode("ascii", errors="replace") == SCHEMA_FP
    return False
