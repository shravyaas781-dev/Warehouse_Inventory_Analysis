"""
src/tools/calibrate.py
───────────────────────
Calibrate the three source datasets and write:
  - config/params.json   (machine-readable parameters)
  - docs/eda/calibration_report.md  (human-readable with provenance notes)

AGENTS.md §5.5.2

Datasets discovered via config/columns.yaml `dataset_files` lists.
Supports the actual files in the repo:
  Zepto:        data/raw/zepto_v2.csv  OR  zepto_v1.xlsx  (v1+v2 merged)
  India Retail: data/raw/sales_data.csv
  UCI:          data/raw/online_retail_ii.csv

Column names are read from config/columns.yaml — fails loudly on mismatch.

CLI:
  python -m src.tools.calibrate
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from scipy.stats import chisquare

from src.common.logging_setup import get_logger, setup_logging
from src.common.uci_clean import RowKind, clean as uci_clean

setup_logging("INFO")
log = get_logger(__name__)

POOL_SIZE    = 20_000
BULK_MIN     = 6
BULK_SHARE   = 0.03   # ASSUMPTION
BASKET_MAX   = 30     # ASSUMPTION


class _NumpyEncoder(json.JSONEncoder):
    """JSON encoder that handles numpy scalar types (np.bool_, np.int64, np.float64, ndarray)."""
    def default(self, obj):
        if isinstance(obj, np.integer):  return int(obj)
        if isinstance(obj, np.floating): return float(obj)
        if isinstance(obj, np.bool_):    return bool(obj)
        if isinstance(obj, np.ndarray):  return obj.tolist()
        return super().default(obj)


# ──────────────────────────────────────────────────────────────────────────────
# Config loading and dataset discovery
# ──────────────────────────────────────────────────────────────────────────────

def _load_col_map() -> dict:
    with open("config/columns.yaml", encoding="utf-8") as f:
        return yaml.safe_load(f)


def _resolve_dataset(key: str, col_map: dict) -> Path:
    """Find the first existing file from the dataset_files probe list."""
    candidates = col_map.get("dataset_files", {}).get(key, [])
    for path_str in candidates:
        p = Path(path_str)
        if p.exists():
            log.info("dataset found", key=key, path=str(p))
            return p
    tried = ", ".join(candidates)
    raise FileNotFoundError(
        f"Dataset missing: '{key}'. Tried: {tried}. "
        f"Download and place in data/raw/, then edit config/columns.yaml if needed."
    )


def _read_csv_robust(path: Path, **kwargs) -> pd.DataFrame:
    """Read CSV trying utf-8 then latin-1 encoding."""
    for enc in ("utf-8", "latin-1", "cp1252"):
        try:
            return pd.read_csv(path, encoding=enc, **kwargs)
        except UnicodeDecodeError:
            continue
    raise ValueError(f"Cannot decode {path} with any supported encoding")


def _read_dataset(path: Path, **kwargs) -> pd.DataFrame:
    """Read CSV or xlsx automatically."""
    if path.suffix.lower() in (".xlsx", ".xls"):
        return pd.read_excel(path, **kwargs)
    return _read_csv_robust(path, **kwargs)


def _check_columns(df: pd.DataFrame, expected: dict, dataset: str) -> pd.DataFrame:
    """Rename columns per mapping; fail loudly if a required column is missing."""
    # Filter out non-column keys like those starting with underscore
    col_expected = {k: v for k, v in expected.items() if not k.startswith("_")}
    rename = {v: k for k, v in col_expected.items() if v in df.columns}
    df = df.rename(columns=rename)
    for key in col_expected:
        if key not in df.columns and col_expected[key] not in df.columns:
            raise KeyError(
                f"[{dataset}] Column '{col_expected[key]}' (→ '{key}') not found. "
                f"Available: {list(df.columns)}. Edit config/columns.yaml."
            )
    return df


# ──────────────────────────────────────────────────────────────────────────────
# Zepto calibration
# ──────────────────────────────────────────────────────────────────────────────

def _calibrate_zepto(raw_path: Path, col_map: dict) -> dict:
    log.info("calibrating Zepto", path=str(raw_path))

    # If the resolved path is zepto_v1.xlsx or zepto_v2.csv, also try to load
    # the sibling file and merge both to increase SKU diversity.
    df = _read_dataset(raw_path)
    sibling_candidates = [
        Path("data/raw/zepto_v1.xlsx"),
        Path("data/raw/zepto_v2.csv"),
    ]
    for sib in sibling_candidates:
        if sib.exists() and sib != raw_path:
            try:
                df2 = _read_dataset(sib)
                df = pd.concat([df, df2], ignore_index=True)
                log.info("merged zepto sibling", sibling=str(sib), total_rows=len(df))
            except Exception as exc:
                log.warning("could not merge zepto sibling", sibling=str(sib), error=str(exc))

    df = _check_columns(df, col_map["zepto"], "zepto")

    # Deduplicate on (product_name, category, mrp_inr)
    df = df.drop_duplicates(subset=["product_name", "category", "mrp_inr"])

    # Build SKU ids: slug + short hash
    def _slug(name: str) -> str:
        return re.sub(r"[^a-z0-9]+", "-", name.lower().strip())[:20]

    catalog = []
    for i, (_, row) in enumerate(df.iterrows()):
        slug = _slug(str(row["product_name"]))
        sku  = f"ZPT-{i:05d}"
        catalog.append({
            "sku":              sku,
            "product_name":     str(row["product_name"]),
            "category":         str(row["category"]),
            "mrp_inr":          float(row["mrp_inr"]) if pd.notna(row["mrp_inr"]) else 0.0,
            "selling_price_inr":float(row.get("selling_price_inr", row.get("mrp_inr", 0))) if pd.notna(row.get("selling_price_inr", None)) else 0.0,
            "out_of_stock":     bool(row.get("out_of_stock", False)),
            "available_quantity": float(row.get("available_quantity", 0)) if pd.notna(row.get("available_quantity", None)) else 0.0,
        })

    total = len(catalog)
    oos_share = sum(1 for c in catalog if c["out_of_stock"]) / max(total, 1)
    log.info("Zepto", skus=total, oos_share=round(oos_share, 4))

    # Opening stock profile: ratio of available_quantity to median
    avail = np.array([c["available_quantity"] for c in catalog])
    median_avail = float(np.median(avail[avail > 0])) if avail.any() else 1.0
    opening_profile = {c["sku"]: 0.0 if c["out_of_stock"] else c["available_quantity"] / median_avail
                       for c in catalog}

    return {
        "catalog":          catalog,
        "oos_share":        oos_share,
        "opening_profile":  opening_profile,
    }


# ──────────────────────────────────────────────────────────────────────────────
# India Retail Sales calibration
# ──────────────────────────────────────────────────────────────────────────────

def _calibrate_india(raw_path: Path, col_map: dict) -> dict:
    log.info("calibrating India Retail Sales", path=str(raw_path))
    df = _read_dataset(raw_path)
    df = _check_columns(df, col_map["india_retail"], "india_retail")

    # Provenance indicators (AGENTS.md §5.5.1)
    qty_chi, qty_p = chisquare(df["quantity"].value_counts().sort_index().values)
    city_chi, city_p = chisquare(df["city"].value_counts().values)
    ch_chi, ch_p   = chisquare(df["channel"].value_counts().values)

    is_likely_synthetic = (qty_p > 0.1 and city_p > 0.1)
    log.info("provenance indicators",
             qty_chi_p=round(qty_p, 4), city_chi_p=round(city_p, 4), likely_synthetic=is_likely_synthetic)

    # City and region shares
    city_shares  = (df.groupby("city").size() / len(df)).to_dict()
    region_shares = (df.groupby("region").size() / len(df)).to_dict()

    # Hub: highest-demand city per region
    region_top_city = df.groupby(["region", "city"]).size().reset_index(name="count")
    region_top_city = region_top_city.sort_values("count", ascending=False).groupby("region").first()
    hubs = [
        {"warehouse_id": f"WH-{row.city[:3].upper()}", "region": region, "hub_city": row.city,
         "share": float(region_shares.get(region, 0.25))}
        for region, row in region_top_city.iterrows()
    ]
    city_to_hub = {}
    for h in hubs:
        cities_in_region = df[df["region"] == h["region"]]["city"].unique()
        for c in cities_in_region:
            city_to_hub[c] = h["warehouse_id"]

    # Channel mix
    channel_mix = (df.groupby("channel").size() / len(df)).to_dict()

    # Weekday profile
    if "date" in df.columns:
        df["weekday"] = pd.to_datetime(df["date"], errors="coerce").dt.dayofweek
        wd_counts = df.groupby("weekday").size()
        wd_mean   = wd_counts.mean()
        weekday_factors = (wd_counts / wd_mean).to_dict()
    else:
        weekday_factors = {i: 1.0 for i in range(7)}

    # Joint retail pool: (city, channel, quantity) tuples resampled from real rows + sku drawn independently
    # We store tuples without sku (sku is assigned at calibration step using catalog)
    joint_cols = ["city", "channel", "quantity"]
    pool_rows = df[joint_cols].dropna().sample(n=min(POOL_SIZE, len(df)), replace=True, random_state=42).to_dict("records")

    return {
        "hubs":              hubs,
        "city_to_hub":       city_to_hub,
        "city_shares":       city_shares,
        "channel_mix":       channel_mix,
        "weekday_factors":   weekday_factors,
        "raw_retail_pool":   pool_rows,   # without sku — added in final merge
        "india_provenance": {
            "likely_synthetic": is_likely_synthetic,
            "qty_chisq_p":      round(qty_p, 4),
            "city_chisq_p":     round(city_p, 4),
        },
    }


# ──────────────────────────────────────────────────────────────────────────────
# UCI calibration
# ──────────────────────────────────────────────────────────────────────────────

def _calibrate_uci(raw_path: Path, col_map: dict) -> dict:
    log.info("calibrating UCI Online Retail II", path=str(raw_path))
    raw_df = _read_dataset(raw_path, low_memory=False) if raw_path.suffix == ".csv" else _read_dataset(raw_path)

    # uci_clean normalises raw column names internally (UnitPrice→Price, InvoiceNo→Invoice, etc.)
    # and adds row_kind. We run it first on the raw dataframe.
    df = uci_clean(raw_df)

    # Now apply our canonical pipeline rename (e.g. "StockCode" -> "stock_code") for metrics only.
    # uci_clean uses original UCI names inside; we leave the df as-is and access by UCI names below.
    sales   = df[df["row_kind"] == RowKind.SALE.value].copy()
    returns = df[df["row_kind"] == RowKind.RETURN.value].copy()
    damage  = df[df["row_kind"] == RowKind.DAMAGE_WRITEOFF.value].copy()
    adjust  = df[df["row_kind"] == RowKind.ADJUSTMENT_WRITEOFF.value].copy()


    n_sales = len(sales)
    return_rate    = len(returns) / max(n_sales, 1)
    damage_rate    = len(damage)  / max(n_sales, 1)
    adjustment_rate = len(adjust) / max(n_sales, 1)
    log.info("UCI rates", sales=n_sales, return_rate=round(return_rate, 6),
             damage_rate=round(damage_rate, 6), adjustment_rate=round(adjustment_rate, 6))

    def _quantile_table(series: pd.Series, n: int = 20) -> list[list[float]]:
        percs = np.linspace(0, 100, n + 1)[1:]
        vals  = np.percentile(series.values, percs)
        return [[round(p / 100, 4), round(v, 2)] for p, v in zip(percs, vals)]

    sale_qty = sales["Quantity"].abs()
    bulk_sales = sale_qty[sale_qty >= BULK_MIN]

    # Basket size: lines per invoice
    if "Invoice" in sales.columns:
        basket_sizes = sales.groupby("Invoice").size()
    else:
        basket_sizes = pd.Series([1])

    # SKU popularity (Zipf)
    if "StockCode" in sales.columns:
        sku_counts = sales["StockCode"].value_counts()
        ranks = np.arange(1, len(sku_counts) + 1)
        counts_arr = sku_counts.values.astype(float)
        exponent = float(np.polyfit(np.log(ranks), np.log(counts_arr + 1), 1)[0])
    else:
        exponent = -1.0

    return {
        "return_rate":       round(return_rate, 6),
        "damage_rate":       round(damage_rate, 6),
        "adjustment_rate":   round(adjustment_rate, 6),
        "bulk_quantity_table": _quantile_table(bulk_sales) if len(bulk_sales) else [[1.0, 10]],
        "return_qty_table":    _quantile_table(returns["Quantity"].abs()) if len(returns) else [[1.0, 2]],
        "writeoff_qty_tables": {
            "damage":     _quantile_table(damage["Quantity"].abs()) if len(damage) else [[1.0, 35]],
            "adjustment": _quantile_table(adjust["Quantity"].abs()) if len(adjust) else [[1.0, 76]],
        },
        "basket_size_table": _quantile_table(basket_sizes),
        "zipf_exponent":     round(exponent, 4),
    }


# ──────────────────────────────────────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────────────────────────────────────

def calibrate() -> None:
    col_map = _load_col_map()

    # Discover datasets via columns.yaml probe lists
    zepto_path = _resolve_dataset("zepto",        col_map)
    india_path = _resolve_dataset("india_retail", col_map)
    uci_path   = _resolve_dataset("uci",          col_map)

    zepto = _calibrate_zepto(zepto_path, col_map)
    india = _calibrate_india(india_path, col_map)
    uci   = _calibrate_uci(uci_path,    col_map)

    # Assign skus to retail pool tuples using sku_weights
    catalog     = zepto["catalog"]
    n_skus      = len(catalog)
    sku_ids     = [c["sku"] for c in catalog]
    # Uniform weight to start (Zipf exponent applied after verifying UCI SKU coverage)
    sku_weights = {s: 1.0 / n_skus for s in sku_ids}

    rng = np.random.default_rng(42)
    sku_arr = np.array(sku_ids)

    # Build retail_pool: assign sku to each raw India Retail Sales tuple
    retail_pool = []
    for row in india["raw_retail_pool"]:
        sku = rng.choice(sku_arr)
        retail_pool.append({"sku": str(sku), "city": row["city"],
                            "channel": row["channel"], "quantity": int(row["quantity"])})

    # Build bulk_pool
    bulk_pool = [{"sku": str(rng.choice(sku_arr)), "city": "Delhi", "channel": "Wholesale", "quantity": 6}
                 for _ in range(min(5000, POOL_SIZE))]

    # Festive cities: top 3 demand cities
    top_cities = sorted(india["city_shares"], key=india["city_shares"].get, reverse=True)[:3]

    params = {
        "catalog":           catalog,
        "sku_weights":       sku_weights,
        "opening_profile":   zepto["opening_profile"],
        "hubs":              india["hubs"],
        "city_to_hub":       india["city_to_hub"],
        "city_shares":       india["city_shares"],
        "channel_mix":       india["channel_mix"],
        "weekday_factors":   india["weekday_factors"],
        "retail_pool":       retail_pool,
        "bulk_pool":         bulk_pool,
        "festive_cities":    top_cities,
        "bulk_quantity_table": uci["bulk_quantity_table"],
        "basket_size_table": uci["basket_size_table"],
        "basket_max":        BASKET_MAX,
        "return_rate":       uci["return_rate"],
        "return_qty_table":  uci["return_qty_table"],
        "damage_rate":       uci["damage_rate"],
        "adjustment_rate":   uci["adjustment_rate"],
        "writeoff_qty_tables": uci["writeoff_qty_tables"],
        "writeoff_max_fraction": 0.2,  # ASSUMPTION
        "bulk_share":        BULK_SHARE,
        "zipf_exponent":     uci["zipf_exponent"],
        "india_provenance":  india["india_provenance"],
        "festive_rate_mult": 5.0,      # ASSUMPTION
        "spike_mult":        8.0,      # ASSUMPTION
        "disruption_lead_mult": 3.0,   # ASSUMPTION
        "assumptions": [
            "BULK_SHARE=0.03 — no dataset says how much Indian demand is bulk",
            "BASKET_MAX=30 — caps UCI basket sizes",
            "RETURN_DELAY_DAYS=1-7 — no dataset gives the delay",
            "LEAD_TIME_DAYS=2-7 — supplier lead times not in any dataset",
            "OPENING_DAYS_COVER=15 — scales Zepto stock to simulated demand",
            "SAFETY_FACTOR=1.2 — reorder-point policy",
            "SIM_DAY_SECONDS=60 — one simulated day = 60 real seconds",
            "TARGET_RATE=50 events/s",
            "FESTIVE_RATE_MULT=5x — between UCI p95 and peak ratios",
            "SPIKE_MULT=8x — strength of injected sku-spike anomaly",
            "DISRUPTION_LEAD_MULT=3x — strength of supply-disruption scenario",
            "WRITEOFF_MAX_FRACTION=0.2 — keeps huge UCI write-offs from wiping stock",
            "SKU independent of city and channel — no dataset links them",
        ],
    }

    # Write params.json  (use NumpyEncoder to handle np.bool_, np.int64, etc.)
    Path("config").mkdir(exist_ok=True)
    with open("config/params.json", "w", encoding="utf-8") as f:
        json.dump(params, f, indent=2, cls=_NumpyEncoder)
    log.info("params.json written", skus=n_skus, retail_pool=len(retail_pool))

    # Write calibration_report.md
    Path("docs/eda").mkdir(parents=True, exist_ok=True)
    _write_report(params, uci, india, zepto)
    log.info("calibration_report.md written")


def _write_report(params, uci, india, zepto) -> None:
    lines = [
        "# Calibration Report",
        "\n> Synthetic data calibrated to public datasets — never 'real demand'.\n",
        "## Zepto Inventory Dataset",
        f"- SKUs after deduplication: {len(params['catalog'])}",
        f"- Out-of-stock share: {zepto['oos_share']:.2%}",
        "\n## India Retail Sales Dataset",
        f"- Hubs (one per region): {[h['warehouse_id'] for h in params['hubs']]}",
        f"- Channel mix: {params['channel_mix']}",
        f"- Provenance: likely_synthetic={india['india_provenance']['likely_synthetic']}",
        f"  (qty χ² p={india['india_provenance']['qty_chisq_p']}, city χ² p={india['india_provenance']['city_chisq_p']})",
        "\n## UCI Online Retail II",
        f"- Return rate: {uci['return_rate']:.4%}",
        f"- Damage write-off rate: {uci['damage_rate']:.6%}",
        f"- Adjustment write-off rate: {uci['adjustment_rate']:.6%}",
        f"- Zipf exponent (SKU rank-frequency): {uci['zipf_exponent']}",
        "\n## Assumptions (not estimated from data)",
    ]
    for a in params["assumptions"]:
        lines.append(f"- {a}")
    with open("docs/eda/calibration_report.md", "w", encoding="utf-8") as f:
        f.write("\n".join(lines))


if __name__ == "__main__":
    setup_logging("INFO")
    calibrate()
