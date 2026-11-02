# Calibration Report

> Synthetic data calibrated to public datasets — never 'real demand'.

## Zepto Inventory Dataset
- SKUs after deduplication: 3719
- Out-of-stock share: 12.13%

## India Retail Sales Dataset
- Hubs (one per region): ['WH-BHO', 'WH-KOL', 'WH-LUC', 'WH-BEN', 'WH-MUM']
- Channel mix: {'Marketplace': 0.19873333333333335, 'Online': 0.58, 'Retail Store': 0.22126666666666667}
- Provenance: likely_synthetic=False
  (qty χ² p=0.7783, city χ² p=0.0)

## UCI Online Retail II
- Return rate: 1.7857%
- Damage write-off rate: 0.029900%
- Adjustment write-off rate: 0.305200%
- Zipf exponent (SKU rank-frequency): -1.3602

## Assumptions (not estimated from data)
- BULK_SHARE=0.03 — no dataset says how much Indian demand is bulk
- BASKET_MAX=30 — caps UCI basket sizes
- RETURN_DELAY_DAYS=1-7 — no dataset gives the delay
- LEAD_TIME_DAYS=2-7 — supplier lead times not in any dataset
- OPENING_DAYS_COVER=15 — scales Zepto stock to simulated demand
- SAFETY_FACTOR=1.2 — reorder-point policy
- SIM_DAY_SECONDS=60 — one simulated day = 60 real seconds
- TARGET_RATE=50 events/s
- FESTIVE_RATE_MULT=5x — between UCI p95 and peak ratios
- SPIKE_MULT=8x — strength of injected sku-spike anomaly
- DISRUPTION_LEAD_MULT=3x — strength of supply-disruption scenario
- WRITEOFF_MAX_FRACTION=0.2 — keeps huge UCI write-offs from wiping stock
- SKU independent of city and channel — no dataset links them