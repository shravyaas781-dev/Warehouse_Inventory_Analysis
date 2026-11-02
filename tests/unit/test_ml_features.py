"""
tests/unit/test_ml_features.py
───────────────────────────────
Unit tests for src/ml/features.py — no Kafka, no DB, no model files.
"""
import math

import numpy as np
import pytest

from src.ml.features import (
    ANOMALY_FEATURE_NAMES,
    FEATURE_HASH,
    FORECAST_FEATURE_NAMES,
    compute_anomaly_features,
    compute_forecast_features,
    feature_hash,
)


def _base_msg():
    return {
        "window_start":         "2024-01-01T00:00:00+00:00",
        "window_end":           "2024-01-01T00:01:00+00:00",
        "warehouse_id":         "WH-BLR",
        "sku":                  "ZPT-00001",
        "outbound_units":       10,
        "inbound_units":        5,
        "return_units":         1,
        "writeoff_units":       0,
        "event_count":          20,
        "stock_end":            50,
        "ema_demand":           8.5,
        "days_of_cover":        6.25,
        "sliding_avg_outbound": 9.0,
        "lags_outbound":        [10, 9, 11, 8, 12, 7],
        "sim_weekday":          2,
    }


class TestAnomalyFeatures:
    def test_output_shape(self):
        feat = compute_anomaly_features(_base_msg())
        assert feat.shape == (len(ANOMALY_FEATURE_NAMES),)

    def test_output_dtype(self):
        feat = compute_anomaly_features(_base_msg())
        assert feat.dtype == np.float32

    def test_no_nan_or_inf(self):
        feat = compute_anomaly_features(_base_msg())
        assert not np.isnan(feat).any()
        assert not np.isinf(feat).any()

    def test_zero_stock_does_not_divide_by_zero(self):
        msg = _base_msg()
        msg["stock_end"] = 0
        feat = compute_anomaly_features(msg)
        assert not np.isnan(feat).any()

    def test_zero_sliding_avg_does_not_divide_by_zero(self):
        msg = _base_msg()
        msg["sliding_avg_outbound"] = 0
        feat = compute_anomaly_features(msg)
        assert not np.isnan(feat).any()

    def test_days_of_cover_log1p(self):
        msg = _base_msg()
        msg["days_of_cover"] = 10.0
        feat = compute_anomaly_features(msg)
        # log1p(10) ≈ 2.398
        idx = ANOMALY_FEATURE_NAMES.index("log1p_days_of_cover")
        assert abs(float(feat[idx]) - math.log1p(10.0)) < 1e-4

    def test_weekday_encoding_circular(self):
        msg0 = _base_msg(); msg0["sim_weekday"] = 0
        msg7 = _base_msg(); msg7["sim_weekday"] = 7  # 7 % 7 = 0
        f0 = compute_anomaly_features(msg0)
        f7 = compute_anomaly_features(msg7)
        sin_idx = ANOMALY_FEATURE_NAMES.index("weekday_sin")
        cos_idx = ANOMALY_FEATURE_NAMES.index("weekday_cos")
        assert abs(float(f0[sin_idx]) - float(f7[sin_idx])) < 1e-5
        assert abs(float(f0[cos_idx]) - float(f7[cos_idx])) < 1e-5


class TestForecastFeatures:
    def test_output_shape(self):
        feat = compute_forecast_features(_base_msg(), horizon=1)
        assert feat.shape == (len(FORECAST_FEATURE_NAMES),)

    def test_horizon_in_features(self):
        h_idx = FORECAST_FEATURE_NAMES.index("horizon")
        for h in range(1, 6):
            feat = compute_forecast_features(_base_msg(), horizon=h)
            assert int(feat[h_idx]) == h

    def test_no_nan_or_inf(self):
        feat = compute_forecast_features(_base_msg(), horizon=3)
        assert not np.isnan(feat).any()
        assert not np.isinf(feat).any()

    def test_lag_padding_when_short(self):
        msg = _base_msg()
        msg["lags_outbound"] = [5, 6]  # only 2 lags, should be padded
        feat = compute_forecast_features(msg, horizon=1)
        assert not np.isnan(feat).any()


class TestFeatureHash:
    def test_hash_is_stable(self):
        """The same code should always produce the same hash."""
        assert feature_hash() == FEATURE_HASH

    def test_hash_is_64_hex_chars(self):
        assert len(FEATURE_HASH) == 64
        assert all(c in "0123456789abcdef" for c in FEATURE_HASH)
