"""
src/common/uci_clean.py
────────────────────────
Shared UCI Online Retail II cleaning rules.

Used by both `src/tools/eda.py` and `src/tools/calibrate.py`.
Extracted so neither tool duplicates or drifts from the other.

Public API
──────────
  DAMAGE_KEYWORDS : frozenset[str]
  RowKind         : enum  (SALE | RETURN | DAMAGE_WRITEOFF | ADJUSTMENT_WRITEOFF | EXCLUDED)
  classify(row)   -> RowKind
  clean(df)       -> DataFrame   # applies all rules, returns classified rows
"""
from __future__ import annotations

import re
from enum import Enum

import pandas as pd

# ──────────────────────────────────────────────────────────────────────────────
# Damage keywords (AGENTS.md §5.5.2)
# ──────────────────────────────────────────────────────────────────────────────

DAMAGE_KEYWORDS: frozenset[str] = frozenset({
    "damage",
    "smash",
    "broken",
    "destroy",
    "thrown",
    "unsaleable",
    "faulty",
    "crushed",
    "wet",
    "mouldy",
    "rust",
})

_DAMAGE_PATTERN = re.compile(
    "|".join(re.escape(kw) for kw in DAMAGE_KEYWORDS),
    re.IGNORECASE,
)

# ──────────────────────────────────────────────────────────────────────────────
# Row classification
# ──────────────────────────────────────────────────────────────────────────────

class RowKind(str, Enum):
    SALE              = "SALE"
    RETURN            = "RETURN"
    DAMAGE_WRITEOFF   = "DAMAGE_WRITEOFF"
    ADJUSTMENT_WRITEOFF = "ADJUSTMENT_WRITEOFF"
    EXCLUDED          = "EXCLUDED"


def _is_product_row(stock_code: str) -> bool:
    """True if StockCode looks like a real product (5 digits + optional letters)."""
    return bool(re.match(r"^\d{5}[A-Za-z]*$", str(stock_code).strip()))


def classify(row: pd.Series) -> RowKind:
    """
    Classify one row from the UCI Online Retail II dataset.

    Rules (AGENTS.md §5.5.2):
      SALE:               Quantity > 0, UnitPrice > 0, Invoice does NOT start with 'C'
      RETURN:             Invoice starts with 'C', Quantity < 0, UnitPrice > 0
      DAMAGE_WRITEOFF:    Quantity < 0, UnitPrice == 0, Invoice NOT 'C', description matches damage keyword
      ADJUSTMENT_WRITEOFF:Quantity < 0, UnitPrice == 0, Invoice NOT 'C', any other description
      EXCLUDED:           anything else (Quantity == 0, UnitPrice < 0, …)
    """
    qty   = row.get("Quantity", 0)
    price = row.get("Price", row.get("UnitPrice", 0))
    invoice = str(row.get("Invoice", row.get("InvoiceNo", ""))).strip()
    desc  = str(row.get("Description", ""))

    if qty == 0 or price < 0:
        return RowKind.EXCLUDED

    c_invoice = invoice.startswith("C")

    if qty > 0 and price > 0 and not c_invoice:
        return RowKind.SALE

    if c_invoice and qty < 0 and price > 0:
        return RowKind.RETURN

    if qty < 0 and price == 0 and not c_invoice:
        if _DAMAGE_PATTERN.search(desc):
            return RowKind.DAMAGE_WRITEOFF
        return RowKind.ADJUSTMENT_WRITEOFF

    return RowKind.EXCLUDED


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """
    Apply all UCI cleaning rules and return a DataFrame with a new `row_kind` column.

    Steps (AGENTS.md §5.5.2):
      1. Strip and upper-case `StockCode`; keep only product rows (^\\d{5}[A-Za-z]*$).
      2. Drop Quantity == 0 and UnitPrice < 0.
      3. Keep rows with a missing CustomerID.
      4. Classify each row into RowKind.

    Parameters
    ----------
    df:
        Raw DataFrame from reading the UCI CSV.

    Returns
    -------
    DataFrame with original columns plus `row_kind` (str).
    Rows with RowKind.EXCLUDED are retained with their label for counting purposes.
    Call df[df.row_kind != RowKind.EXCLUDED.value] to get only useful rows.
    """
    # Normalise column names — the two UCI xlsx sheets may use different names
    col_map: dict[str, str] = {}
    for col in df.columns:
        c = col.strip()
        col_map[col] = c
    df = df.rename(columns=col_map)

    # Map variant column names to canonical names
    if "UnitPrice" in df.columns and "Price" not in df.columns:
        df = df.rename(columns={"UnitPrice": "Price"})
    if "InvoiceNo" in df.columns and "Invoice" not in df.columns:
        df = df.rename(columns={"InvoiceNo": "Invoice"})
    if "Customer ID" in df.columns and "CustomerID" not in df.columns:
        df = df.rename(columns={"Customer ID": "CustomerID"})

    # Rule 1: strip + upper StockCode, keep only product rows
    df["StockCode"] = df["StockCode"].astype(str).str.strip().str.upper()
    df = df[df["StockCode"].apply(_is_product_row)].copy()

    # Rule 2: drop Quantity == 0 and Price < 0
    df = df[df["Quantity"] != 0]
    df = df[df["Price"] >= 0]

    # Rule 3: keep rows regardless of missing CustomerID (do NOT drop them)
    # (nothing to do — we don't filter on CustomerID)

    # Rule 4: classify
    df["row_kind"] = df.apply(classify, axis=1).astype(str)

    return df.reset_index(drop=True)
