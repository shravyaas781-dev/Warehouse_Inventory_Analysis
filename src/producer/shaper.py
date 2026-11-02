"""
src/producer/shaper.py
───────────────────────
The shaper: Kafka producer of `inventory-events` (Avro, keyed) and
consumer of `gen-*` staging topics from Kafka Connect Datagen.

Processing order per AGENTS.md §5.5.5:
  1. Consume gen-retail / gen-bulk / gen-festive  (group: shaper)
  2. Mix: each order is bulk with probability BULK_SHARE, else retail
  3. Pace: Poisson arrivals governed by rate(t) and scenario multipliers
  4. Stamp: monotonic event_time (scheduled, not wall-clock send time)
  5. Resolve location: warehouse_id = city_to_hub[city]
  6. Emit opening balances (ADJUSTMENT, zone=OPENING)
  7. Replenishment (closed-loop reorder point policy)
  8. Returns (ReturnScheduler)
  9. Write-offs (DAMAGE / ADJUSTMENT)
  10. Scenarios (festive, sku-spike, writeoff-burst, supply-disruption)
  11. Fault injection (duplicates, late events, malformed bytes)
  12. Publish to inventory-events as Avro; append to emitted-event log

CLI:
  python -m src.producer.shaper [--source datagen|local] [--clock wall|virtual]
         [--rate RATE] [--seed SEED] [--duration S] [--max-events N]
         [--sim-days D] [--active-skus N] [--scenarios PATH]
         [--replenishment policy|agent|none] [--writeoff-scale F]
         [--start ISO] [--clean]
"""
from __future__ import annotations

import argparse
import json
import signal
import time
import uuid
import zlib
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Optional

import numpy as np
import yaml

from config.settings import settings as _settings
from src.common.avro_codec import encode as avro_encode, make_fp_header
from src.common.kafka_utils import make_producer, make_consumer, safe_flush
from src.common.logging_setup import get_logger, setup_logging
from src.common.models import (
    EventSource, EventType, InventoryEvent, TransferDirection,
)
from src.common.simtime import sim_day, sim_weekday
from src.producer.derived_events import ReturnScheduler, maybe_emit_writeoffs, expand_bulk_basket
from src.producer.faults import FaultInjector
from src.producer.pools import RetailPool, BulkPool, FestivePool
from src.producer.replenishment import ReplenishmentPlanner
from src.producer.scenarios import ScenarioEngine
from src.producer.stock_model import StockModel

log = get_logger(__name__)

_running = True


def _handle_signal(sig, frame) -> None:  # noqa: ANN001
    global _running
    _running = False


def _zone(sku: str) -> str:
    return f"Z{zlib.crc32(sku.encode()) & 0xFFFFFFFF % 8}"


# ──────────────────────────────────────────────────────────────────────────────
# Load params.json
# ──────────────────────────────────────────────────────────────────────────────

def _load_params() -> dict[str, Any]:
    p = Path("config/params.json")
    if not p.exists():
        raise FileNotFoundError(
            "config/params.json not found. Run `make calibrate` first."
        )
    with p.open("r", encoding="utf-8") as f:
        return json.load(f)


# ──────────────────────────────────────────────────────────────────────────────
# Emitted-event log
# ──────────────────────────────────────────────────────────────────────────────

class EventLog:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._f = path.open("a", encoding="utf-8")

    def write(self, event: InventoryEvent, fault_kind: str | None = None) -> None:
        d = json.loads(event.model_dump_json())
        if fault_kind:
            d["_fault_kind"] = fault_kind
        self._f.write(json.dumps(d) + "\n")

    def close(self) -> None:
        self._f.flush()
        self._f.close()


# ──────────────────────────────────────────────────────────────────────────────
# Datagen consumer helper
# ──────────────────────────────────────────────────────────────────────────────

def _consume_datagen_tuple(consumer, timeout: float = 0.01) -> dict | None:
    """Poll one message from the gen-* consumer. Returns parsed JSON dict or None."""
    msg = consumer.poll(timeout)
    if msg is None or msg.error():
        return None
    try:
        return json.loads(msg.value())
    except Exception:
        return None


# ──────────────────────────────────────────────────────────────────────────────
# Publish helpers
# ──────────────────────────────────────────────────────────────────────────────

def _publish_event(
    producer,
    event: InventoryEvent,
    topic: str,
    event_log: EventLog,
    fault_kind: str | None = None,
) -> None:
    """Encode as Avro and produce to Kafka with schema fingerprint header."""
    try:
        raw = avro_encode(event.to_avro_dict())
    except Exception as exc:
        log.error("avro encode failed", sku=event.sku, error=str(exc))
        return
    producer.produce(
        topic=topic,
        key=event.kafka_key.encode(),
        value=raw,
        headers=make_fp_header(),
        on_delivery=_on_delivery,
    )
    event_log.write(event, fault_kind)


def _on_delivery(err, msg) -> None:
    if err:
        log.error("delivery failed", error=str(err), topic=msg.topic())


# ──────────────────────────────────────────────────────────────────────────────
# Main shaper loop
# ──────────────────────────────────────────────────────────────────────────────

def run_shaper(args: argparse.Namespace) -> None:
    setup_logging("INFO")
    signal.signal(signal.SIGINT,  _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    cfg    = _settings
    rng    = np.random.default_rng(args.seed)
    run_id = str(uuid.uuid4())
    seq: list[int] = [0]  # mutable counter for uuid5 sequences

    # ── Load params ──────────────────────────────────────────────────────────
    params = _load_params()
    catalog:         list[dict] = params["catalog"]
    city_to_hub:     dict       = params["city_to_hub"]
    sku_weights_map: dict       = params.get("sku_weights", {})
    hubs:            list[str]  = [h["warehouse_id"] for h in params["hubs"]]

    active_skus_count = args.active_skus
    all_skus = [s["sku"] for s in catalog]
    # Use the top N skus by sku_weight
    sku_w = [sku_weights_map.get(s, 1.0) for s in all_skus]
    sku_order = np.argsort(sku_w)[::-1]
    active_skus = [all_skus[i] for i in sku_order[:active_skus_count]]

    # ── Clock setup ──────────────────────────────────────────────────────────
    virtual = args.clock == "virtual"
    if virtual:
        if args.start:
            now = datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc)
        else:
            now = datetime.now(timezone.utc).replace(microsecond=0)
        run_start = now
    else:
        now = datetime.now(timezone.utc)
        run_start = now

    sds = cfg.sim_day_seconds

    # ── Pools / source ───────────────────────────────────────────────────────
    source = args.source
    if source == "local":
        retail_pool  = RetailPool(params, rng)
        bulk_pool    = BulkPool(params, rng)
        festive_pool = FestivePool(params, rng)
        retail_iter  = iter(retail_pool)
        bulk_iter    = iter(bulk_pool)
        festive_iter = iter(festive_pool)
        gen_consumer = None
    else:
        gen_consumer = make_consumer(
            group_id=cfg.group_shaper,
            topics=[cfg.topic_gen_retail, cfg.topic_gen_bulk, cfg.topic_gen_festive],
            auto_offset_reset="earliest",
        )
        retail_pool = bulk_pool = festive_pool = None
        retail_iter = bulk_iter = festive_iter = None

    # ── Scenario engine ───────────────────────────────────────────────────────
    scenario_engine: ScenarioEngine | None = None
    if args.scenarios and Path(args.scenarios).exists():
        scenario_engine = ScenarioEngine(
            config_path=args.scenarios,
            params=params,
            rng=rng,
            run_start=run_start,
            hub_list=hubs,
            sku_list=active_skus,
        )

    # ── Stock model + replenishment ───────────────────────────────────────────
    stock = StockModel()
    planner = ReplenishmentPlanner(cfg, rng)

    # Pre-seed average daily demand per key from params
    mean_retail_qty = float(np.mean([r["quantity"] for r in params.get("retail_pool", [{"quantity": 2}])]))
    mean_bulk_qty   = float(np.mean([params.get("bulk_quantity_table", [[1.0, 10]])[-1][1]]))
    bulk_share      = float(params.get("bulk_share", 0.03))
    mean_qty        = (1 - bulk_share) * mean_retail_qty + bulk_share * mean_bulk_qty
    hub_shares      = {h["warehouse_id"]: h.get("share", 1.0 / len(hubs)) for h in params["hubs"]}
    sku_weights_arr = np.array([sku_weights_map.get(s, 1.0) for s in active_skus])
    sku_weights_arr = sku_weights_arr / sku_weights_arr.sum()

    for wh in hubs:
        h_share = hub_shares.get(wh, 1.0 / len(hubs))
        for i, sku in enumerate(active_skus):
            d = args.rate * sds * h_share * float(sku_weights_arr[i]) * mean_qty
            planner._avg_daily_demand[(wh, sku)] = d

    # ── Opening balances ──────────────────────────────────────────────────────
    opening_time = now - timedelta(seconds=1)
    opening_evs = planner.opening_adjustments(opening_time)
    producer = make_producer()
    event_log = EventLog(Path("data/truth/emitted_events.jsonl"))

    for ev in opening_evs:
        _publish_event(producer, ev, cfg.topic_events, event_log)
        stock.apply(ev)

    # ── Return scheduler ──────────────────────────────────────────────────────
    ret_scheduler = ReturnScheduler(
        return_rate=float(params.get("return_rate", 0.0172)),
        return_qty_table=params.get("return_qty_table", [[1.0, 2]]),
        return_delay_days=(1, 7),
        sim_day_seconds=sds,
        rng=rng,
    )

    # ── Fault injector ────────────────────────────────────────────────────────
    injector = None if args.clean else FaultInjector(cfg, rng)

    # ── Rate and pacing ───────────────────────────────────────────────────────
    rate = args.rate
    max_events = args.max_events
    duration   = args.duration
    sim_days   = args.sim_days
    deadline_wall = (datetime.now(timezone.utc) + timedelta(seconds=duration)) if duration else None
    deadline_virt = (now + timedelta(seconds=sim_days * sds)) if sim_days else None

    published = 0
    log.info("shaper started", run_id=run_id, source=source, clock=args.clock,
             rate=rate, active_skus=len(active_skus))

    # ── Main loop ─────────────────────────────────────────────────────────────
    while _running:
        # Termination checks
        if max_events and published >= max_events:
            break
        if deadline_wall and datetime.now(timezone.utc) >= deadline_wall:
            break
        if deadline_virt and now >= deadline_virt:
            break

        # Scenario rate multiplier
        scene_mult = scenario_engine.rate_multiplier(now) if scenario_engine else 1.0
        weekday_factor = float(
            params.get("weekday_factors", {}).get(str(sim_weekday(now)), 1.0)
        )
        effective_rate = rate * weekday_factor * scene_mult

        # Inter-arrival time (Poisson)
        if effective_rate > 0:
            iat = float(rng.exponential(1.0 / effective_rate))
        else:
            iat = 0.0

        next_event_time = now + timedelta(seconds=iat)

        if not virtual:
            # Wall clock: sleep to pace
            sleep_s = (next_event_time - datetime.now(timezone.utc)).total_seconds()
            if sleep_s > 0:
                time.sleep(min(sleep_s, 0.5))
            now = datetime.now(timezone.utc)
        else:
            now = next_event_time

        # Flush pending returns due by now
        for ret_ev in ret_scheduler.flush_due(now):
            _publish_event(producer, ret_ev, cfg.topic_events, event_log)
            stock.apply(ret_ev)
            published += 1

        # Get next tuple
        is_bulk = rng.random() < bulk_share
        if source == "local":
            if is_bulk:
                t = next(bulk_iter)
            elif scenario_engine and scenario_engine.active_pool(now) == "festive":
                t = next(festive_iter)
            else:
                t = next(retail_iter)
        else:
            # Consume from appropriate gen-* topic
            raw = _consume_datagen_tuple(gen_consumer)
            if raw is None:
                producer.poll(0)
                continue
            class _T:
                pass
            t = _T()
            t.sku     = raw.get("sku", active_skus[0])
            t.city    = raw.get("city", "Delhi")
            t.channel = raw.get("channel", "Online")
            t.quantity = int(raw.get("quantity", 1))

        # Map city → warehouse
        warehouse_id = city_to_hub.get(t.city, hubs[0] if hubs else "WH-DEFAULT")

        # Scenario: spike multiplier
        spike_mult = 1.0
        if scenario_engine:
            spike_mult = scenario_engine.spike_multiplier(warehouse_id, t.sku, now)
            scenario_engine.record_label(now)

        if is_bulk:
            basket_pool = bulk_pool if source == "local" else None
            if basket_pool is None:
                events = []
                seq[0] += 1
                ev = InventoryEvent(
                    event_id=str(uuid.uuid5(uuid.UUID(run_id), f"ev-{seq[0]}")),
                    event_time=now,
                    warehouse_id=warehouse_id,
                    city=t.city, channel=t.channel, sku=t.sku,
                    event_type=EventType.OUTBOUND,
                    quantity=max(1, int(t.quantity * spike_mult)),
                    zone=_zone(t.sku), source=EventSource.DATAGEN,
                )
                events = [ev]
            else:
                events = expand_bulk_basket(
                    t, iter(basket_pool),
                    params.get("basket_size_table", [[1.0, 1]]),
                    int(params.get("basket_max", 30)),
                    warehouse_id, now, run_id, seq, rng,
                )
        else:
            seq[0] += 1
            ev = InventoryEvent(
                event_id=str(uuid.uuid5(uuid.UUID(run_id), f"ev-{seq[0]}")),
                event_time=now,
                warehouse_id=warehouse_id,
                city=t.city, channel=t.channel, sku=t.sku,
                event_type=EventType.OUTBOUND,
                quantity=max(1, int(t.quantity * spike_mult)),
                zone=_zone(t.sku), source=EventSource.DATAGEN,
            )
            events = [ev]

        for ev in events:
            # Fault injection wrapping
            if injector:
                wrapped = list(injector.wrap(iter([(now, ev)])))
                for fault_kind, payload, _ in wrapped:
                    if isinstance(payload, InventoryEvent):
                        _publish_event(producer, payload, cfg.topic_events, event_log, fault_kind)
                        stock.apply(payload)
                    else:
                        producer.produce(
                            topic=cfg.topic_events,
                            key=b"malformed",
                            value=payload,
                            headers=make_fp_header(),
                        )
                    published += 1
            else:
                _publish_event(producer, ev, cfg.topic_events, event_log)
                stock.apply(ev)
                published += 1

            # Schedule return
            ret_scheduler.schedule(ev, run_id, seq)

            # Write-offs
            current_stock = stock.get(ev.warehouse_id, ev.sku)
            wo_scale = 50.0 if (scenario_engine and scenario_engine.writeoff_burst_active(ev.warehouse_id, ev.sku, now)) else (args.writeoff_scale or 1.0)
            wo_evs = maybe_emit_writeoffs(
                ev, current_stock,
                damage_rate=float(params.get("damage_rate", 0.000085)),
                adjustment_rate=float(params.get("adjustment_rate", 0.00065)),
                writeoff_scale=wo_scale,
                damage_qty_table=params.get("writeoff_qty_tables", {}).get("damage", [[1.0, 35]]),
                adjustment_qty_table=params.get("writeoff_qty_tables", {}).get("adjustment", [[1.0, 76]]),
                writeoff_max_fraction=float(params.get("writeoff_max_fraction", 0.2)),
                rng=rng, run_id=run_id, seq=seq,
            )
            for wo in wo_evs:
                _publish_event(producer, wo, cfg.topic_events, event_log)
                stock.apply(wo)
                published += 1

        # Replenishment check (policy mode only)
        if args.replenishment == "policy":
            for ev in events:
                extras = planner.check_reorder(ev.warehouse_id, ev.sku, now)
                for ex in extras:
                    _publish_event(producer, ex, cfg.topic_events, event_log)
                    stock.apply(ex)
                    published += 1

        producer.poll(0)
        if published % 1000 == 0:
            log.info("shaper progress", published=published, sim_time=now.isoformat())

    # ── End-of-run: idle flush ────────────────────────────────────────────────
    log.info("shaper idle flush — emitting remaining returns")
    for ret_ev in sorted(ret_scheduler.all_pending(), key=lambda e: e.event_time):
        _publish_event(producer, ret_ev, cfg.topic_events, event_log)
        published += 1

    if scenario_engine:
        labels_path = scenario_engine.write_labels(Path("data/truth"))
        log.info("scenario labels written", path=str(labels_path))

    log.info("shaper done", published=published, run_id=run_id)
    safe_flush(producer)
    event_log.close()
    if gen_consumer:
        gen_consumer.close()


# ──────────────────────────────────────────────────────────────────────────────
# CLI
# ──────────────────────────────────────────────────────────────────────────────

def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Inventory event shaper")
    p.add_argument("--source",        choices=["datagen", "local"], default="datagen",
                   help="datagen: consume gen-* topics; local: sample pools in-process")
    p.add_argument("--clock",         choices=["wall", "virtual"],  default="wall",
                   help="wall: real-time pacing; virtual: no sleep, fast dataset generation")
    p.add_argument("--start",         default=None,
                   help="ISO-8601 start time for virtual clock (default: now)")
    p.add_argument("--rate",          type=float, default=_settings.target_rate,
                   help="target events/second")
    p.add_argument("--seed",          type=int,   default=_settings.seed)
    p.add_argument("--active-skus",   type=int,   default=_settings.active_skus)
    p.add_argument("--scenarios",     default=None,
                   help="path to a scenarios YAML file")
    p.add_argument("--replenishment", choices=["policy", "agent", "none"], default="policy")
    p.add_argument("--writeoff-scale", type=float, default=1.0,
                   help="multiply write-off rates by this factor (use >1 for demos)")
    p.add_argument("--max-events",    type=int,   default=0,
                   help="stop after N events (0 = unlimited)")
    p.add_argument("--duration",      type=int,   default=0,
                   help="stop after N seconds of wall-clock time (0 = unlimited)")
    p.add_argument("--sim-days",      type=int,   default=0,
                   help="stop after N simulated days (0 = unlimited)")
    p.add_argument("--clean",         action="store_true",
                   help="disable fault injection")
    return p


if __name__ == "__main__":
    run_shaper(_build_parser().parse_args())
