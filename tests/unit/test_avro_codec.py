"""
tests/unit/test_avro_codec.py
──────────────────────────────
Unit tests for src/common/avro_codec.py — no Kafka, no DB.
"""
import pytest

from src.common.avro_codec import (
    SCHEMA_FP,
    AvroDecodeError,
    check_fp,
    decode,
    encode,
    make_fp_header,
)
from src.common.models import EventSource, EventType, InventoryEvent
from datetime import datetime, timezone


def _sample_dict():
    return {
        "event_id":     "test-event-id-001",
        "event_time":   int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp() * 1000),
        "warehouse_id": "WH-BLR",
        "city":         "Bangalore",
        "channel":      "Online",
        "sku":          "ZPT-00001",
        "event_type":   "OUTBOUND",
        "quantity":     3,
        "zone":         "Z1",
        "source":       "DATAGEN",
        "direction":    None,
        "transfer_id":  None,
    }


def test_encode_decode_roundtrip():
    d = _sample_dict()
    raw = encode(d)
    assert isinstance(raw, bytes)
    result = decode(raw)
    assert result["event_id"] == d["event_id"]
    assert result["quantity"] == d["quantity"]
    assert result["sku"] == d["sku"]


def test_decode_bad_bytes_raises():
    with pytest.raises(AvroDecodeError):
        decode(b"this is not valid avro")


def test_schema_fingerprint_length():
    assert len(SCHEMA_FP) == 16


def test_make_fp_header():
    headers = make_fp_header()
    assert len(headers) == 1
    key, val = headers[0]
    assert key == "x-schema-fp"
    assert val.decode("ascii") == SCHEMA_FP


def test_check_fp_valid():
    assert check_fp(make_fp_header()) is True


def test_check_fp_invalid():
    assert check_fp([("x-schema-fp", b"wrongfingerprint")]) is False


def test_check_fp_missing():
    assert check_fp(None) is False
    assert check_fp([]) is False


def test_encode_inbound_event():
    d = _sample_dict()
    d["event_type"] = "INBOUND"
    d["zone"] = "RETURNS"
    raw = encode(d)
    result = decode(raw)
    assert result["event_type"] == "INBOUND"
    assert result["zone"] == "RETURNS"


def test_encode_transfer_event():
    d = _sample_dict()
    d["event_type"] = "TRANSFER"
    d["direction"]   = "OUT"
    d["transfer_id"] = "TR-001"
    raw = encode(d)
    result = decode(raw)
    assert result["direction"] == "OUT"
    assert result["transfer_id"] == "TR-001"
