"""Silver Layer Quality, Anti-Leakage Imputation & Spatial Aggregation Verification Suite.

Verifies:
- Zero-lookahead causal imputation vs. bidirectional interpolation across forecast origins,
  bounded forward-fill limits, intra-province spatial dispersion (`pm25_min`, `pm25_max`, `pm25_std`),
  and active `station_coverage_ratio`.
- Non-destructive QCVN / sensor-impossible outlier flagging (`0`, `1`, `2`) prior to nulling and imputation.
- Authentic-only masked RMSE evaluation (`evaluate_model_rmse(..., mask=...)`) in `train_global_ann.py`.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pytest
import torch
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LAKEHOUSE_DIR = PROJECT_ROOT / "code" / "lakehouse"
TRAINING_DIR = PROJECT_ROOT / "code" / "training"
for d in (LAKEHOUSE_DIR, TRAINING_DIR):
    if str(d) not in sys.path:
        sys.path.insert(0, str(d))

from spark_session import get_spark_session  # noqa: E402
import spark_preprocess_tedp as sp_tedp  # noqa: E402
import spark_sync_province as sp_sync  # noqa: E402
import train_global_ann as tga  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(
        app_name="Test_Silver_Quality",
        shuffle_partitions=4,
    )
    yield session
    session.stop()


def _sample_station_schema() -> StructType:
    return StructType([
        StructField("node_id", StringType(), False),
        StructField("province_id", StringType(), False),
        StructField("province_name", StringType(), False),
        StructField("station_id", StringType(), False),
        StructField("station_code", StringType(), False),
        StructField("station_name", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("datetime", TimestampType(), False),
        StructField("pm25", DoubleType(), True),
        StructField("pm10", DoubleType(), True),
        StructField("aqi", DoubleType(), True),
    ])


def test_causal_imputation_has_zero_future_leakage_and_spatial_coverage(spark):
    """Causal mode gives bit-identical past values when future is truncated; spatial stats accurate."""
    schema = _sample_station_schema()
    rows_full = [
        ("P_HN", "P_HN", "Hà Nội", "S1", "HN_01", "Hà Nội: S1", 21.0, 105.8, datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc), 40.0, 60.0, 80.0),
        ("P_HN", "P_HN", "Hà Nội", "S2", "HN_02", "Hà Nội: S2", 21.1, 105.9, datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc), 60.0, 80.0, 100.0),
        ("P_HN", "P_HN", "Hà Nội", "S1", "HN_01", "Hà Nội: S1", 21.0, 105.8, datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc), 50.0, 70.0, 90.0),
        ("P_HN", "P_HN", "Hà Nội", "S1", "HN_01", "Hà Nội: S1", 21.0, 105.8, datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc), 200.0, 220.0, 250.0),
        ("P_HN", "P_HN", "Hà Nội", "S2", "HN_02", "Hà Nội: S2", 21.1, 105.9, datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc), 200.0, 220.0, 250.0),
    ]
    rows_prefix = [r for r in rows_full if r[8] <= datetime(2026, 1, 1, 8, 0, tzinfo=timezone.utc)]

    df_full = spark.createDataFrame(rows_full, schema=schema)
    df_prefix = spark.createDataFrame(rows_prefix, schema=schema)
    members_meta = sp_sync.compute_province_members_meta(df_full)

    c_full = sp_sync.aggregate_and_interpolate_province_grid(
        spark, df_full, members_meta,
        start_timestamp="2026-01-01 00:00:00", end_timestamp="2026-01-01 10:00:00",
        imputation_mode="causal", max_ffill_hours=6,
    ).filter(F.col("datetime") <= F.to_timestamp(F.lit("2026-01-01 08:00:00"))).orderBy("datetime").collect()

    c_pref = sp_sync.aggregate_and_interpolate_province_grid(
        spark, df_prefix, members_meta,
        start_timestamp="2026-01-01 00:00:00", end_timestamp="2026-01-01 08:00:00",
        imputation_mode="causal", max_ffill_hours=6,
    ).orderBy("datetime").collect()

    assert len(c_full) == len(c_pref) == 9
    for rf, rp in zip(c_full, c_pref):
        assert rf["pm25"] == rp["pm25"], f"Future leakage detected at {rf['datetime']}!"
        assert rf["pm25_gap_hours"] == rp["pm25_gap_hours"]

    assert c_full[2]["pm25"] == pytest.approx(50.0)
    assert c_full[7]["pm25"] == pytest.approx(50.0)
    assert c_full[8]["pm25"] is None
    assert c_full[8]["pm25_gap_hours"] == 7

    r0 = c_full[0]
    assert r0["pm25"] == pytest.approx(50.0)
    assert r0["pm25_min"] == pytest.approx(40.0)
    assert r0["pm25_max"] == pytest.approx(60.0)
    assert r0["pm25_std"] == pytest.approx(np.sqrt(200.0), rel=1e-4)
    assert r0["station_coverage_ratio"] == pytest.approx(1.0)

    r1 = c_full[1]
    assert r1["station_coverage_ratio"] == pytest.approx(0.5)
    assert r1["pm25_std"] == pytest.approx(0.0)

    b_full = sp_sync.aggregate_and_interpolate_province_grid(
        spark, df_full, members_meta,
        start_timestamp="2026-01-01 00:00:00", end_timestamp="2026-01-01 10:00:00",
        imputation_mode="bidirectional",
    ).orderBy("datetime").collect()
    assert b_full[5]["pm25"] > 100.0


def test_outlier_flagging_and_causal_station_imputation(spark):
    """Outlier flags (0=valid, 1=exceeds_qcvn, 2=sensor_impossible) preserved before nulling."""
    rows = [
        ("P1", "Hà Nội", "S1", "HN_01", "Hà Nội: S1 (KK)", 21.0, 105.8, "2026-01-01 00:00:00", 50.0, 100.0, 70.0),
        ("P1", "Hà Nội", "S1", "HN_01", "Hà Nội: S1 (KK)", 21.0, 105.8, "2026-01-01 01:00:00", 650.0, 100.0, 70.0),
        ("P1", "Hà Nội", "S1", "HN_01", "Hà Nội: S1 (KK)", 21.0, 105.8, "2026-01-01 02:00:00", -10.0, 100.0, 2500.0),
    ]
    df_raw = spark.createDataFrame(rows, schema=sp_tedp.BRONZE_TEDP_SCHEMA)
    df_clean = sp_tedp.clean_and_filter_qcvn(df_raw).orderBy("datetime").collect()

    assert df_clean[0]["pm25_is_outlier"] == 0 and df_clean[0]["pm25"] == pytest.approx(50.0)
    assert df_clean[1]["pm25_is_outlier"] == 1 and df_clean[1]["pm25"] is None
    assert df_clean[2]["pm25_is_outlier"] == 2 and df_clean[2]["pm25"] is None
    assert df_clean[2]["pm10_is_outlier"] == 2 and df_clean[2]["pm10"] is None

    df_imp = sp_tedp.interpolate_and_impute_pollutants(
        sp_tedp.clean_and_filter_qcvn(df_raw), imputation_mode="causal", max_ffill_hours=3
    ).orderBy("datetime").collect()
    assert df_imp[1]["pm25"] == pytest.approx(50.0)
    assert df_imp[1]["pm25_median_filled"] == 0


def test_evaluate_model_rmse_supports_optional_mask():
    """evaluate_model_rmse(..., mask=...) evaluates authentic-only subset cleanly."""
    class _ZeroDeltaModel(torch.nn.Module):
        def forward(self, x, lag0):
            return lag0

    model = _ZeroDeltaModel()
    X = torch.zeros((2, 2, 3))
    lag0 = torch.tensor([[10.0, 20.0], [30.0, 40.0]])
    y = torch.tensor([[12.0, 100.0], [32.0, 42.0]])
    mask = torch.tensor([[1.0, 0.0], [1.0, 1.0]])

    rmse_all, _ = tga.evaluate_model_rmse(model, X, y, lag0, torch.device("cpu"))
    rmse_auth, _ = tga.evaluate_model_rmse(model, X, y, lag0, torch.device("cpu"), mask=mask)
    assert rmse_all > 30.0
    assert rmse_auth == pytest.approx(2.0, abs=1e-5)
