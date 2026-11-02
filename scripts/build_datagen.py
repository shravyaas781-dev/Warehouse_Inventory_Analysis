"""
scripts/build_datagen.py
─────────────────────────
Generate Kafka Connect Datagen connector configs (Avro schemas + properties)
from config/params.json.

Writes config/datagen/retail.{avsc,properties}
         config/datagen/bulk.{avsc,properties}
         config/datagen/festive.{avsc,properties}

AGENTS.md §5.5.4 — "Datagen connector specs"

CLI:
  python scripts/build_datagen.py
"""
from __future__ import annotations

import json
from pathlib import Path

# ─────────────────────────────────────────────────────────────────────────────
# Load params
# ─────────────────────────────────────────────────────────────────────────────

params_path = Path("config/params.json")
if not params_path.exists():
    raise FileNotFoundError("config/params.json not found — run `python -m src.tools.calibrate` first.")

with params_path.open() as f:
    params = json.load(f)

out_dir = Path("config/datagen")
out_dir.mkdir(parents=True, exist_ok=True)

# Derive cities and channels from params
all_cities   = sorted(params.get("city_shares", {}).keys())
festive_cities = params.get("festive_cities", all_cities[:3])
channels     = sorted(params.get("channel_mix", {}).keys())
bulk_qty_max = min(500, int(params.get("bulk_quantity_table", [[1.0, 6]])[-1][1]))

# ─────────────────────────────────────────────────────────────────────────────
# Avro schema builder — Datagen randomises within the enum / range
# ─────────────────────────────────────────────────────────────────────────────

def _gen_schema(name: str, city_options: list[str], channel_options: list[str],
                qty_min: int, qty_max: int) -> dict:
    return {
        "type": "record",
        "name": name,
        "namespace": "inventory.gen",
        "fields": [
            {"name": "sku",      "type": {"type": "string", "arg.properties": {"options": [c["sku"] for c in params["catalog"][:200]]}}},
            {"name": "city",     "type": {"type": "string", "arg.properties": {"options": city_options or ["Delhi"]}}},
            {"name": "channel",  "type": {"type": "string", "arg.properties": {"options": channel_options or ["Online"]}}},
            {"name": "quantity", "type": {"type": "int",    "arg.properties": {"range": {"min": qty_min, "max": qty_max}}}},
        ],
    }


def _connector_properties(name: str, topic: str, schema_filename: str,
                           tasks: int = 1) -> str:
    return f"""name={name}
connector.class=io.confluent.kafka.connect.datagen.DatagenConnector
kafka.topic={topic}
schema.filename=/data/datagen/{schema_filename}
schema.keyfield=sku
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
value.converter.schemas.enable=false
max.interval=20
iterations=-1
tasks.max={tasks}
"""


# ─────────────────────────────────────────────────────────────────────────────
# Retail connector
# ─────────────────────────────────────────────────────────────────────────────

retail_schema = _gen_schema("RetailOrder", all_cities, channels, qty_min=1, qty_max=5)
(out_dir / "retail.avsc").write_text(json.dumps(retail_schema, indent=2))
(out_dir / "retail.properties").write_text(
    _connector_properties("gen-retail", "gen-retail", "retail.avsc")
)

# ─────────────────────────────────────────────────────────────────────────────
# Bulk connector
# ─────────────────────────────────────────────────────────────────────────────

bulk_schema = _gen_schema("BulkOrder", all_cities, ["Wholesale", "B2B"], qty_min=6, qty_max=bulk_qty_max)
(out_dir / "bulk.avsc").write_text(json.dumps(bulk_schema, indent=2))
(out_dir / "bulk.properties").write_text(
    _connector_properties("gen-bulk", "gen-bulk", "bulk.avsc")
)

# ─────────────────────────────────────────────────────────────────────────────
# Festive connector
# ─────────────────────────────────────────────────────────────────────────────

festive_schema = _gen_schema("FestiveOrder", festive_cities, channels, qty_min=1, qty_max=8)
(out_dir / "festive.avsc").write_text(json.dumps(festive_schema, indent=2))
(out_dir / "festive.properties").write_text(
    _connector_properties("gen-festive", "gen-festive", "festive.avsc")
)

print("Datagen configs written to config/datagen/")
print(f"  retail:  cities={len(all_cities)}, channels={len(channels)}, qty=1-5")
print(f"  bulk:    cities={len(all_cities)}, channels=Wholesale/B2B, qty=6-{bulk_qty_max}")
print(f"  festive: cities={festive_cities}, channels={len(channels)}, qty=1-8")
