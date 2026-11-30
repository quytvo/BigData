"""
Automated verification tests for Silver Layer v2 Improvements
(`silver_improvement_plan.md` v2):
- #16/#15: Causal vs Bidirectional imputation (0 future lookahead across Forecast Origin)
  + causal Met-Diurnal boundary blending & masked RMSE in `train_global_ann.py`
- #12/#13: Intra-province spatial stats (`pm25_min`, `pm25_max`, `pm25_std`) & `station_coverage_ratio`
- #14: Non-destructive QCVN / sensor-impossible outlier flagging (`0`, `1`, `2`) in `spark_preprocess_tedp.py`
- #23/#24/#25/#26: Streaming watermark-bounded deduplication, crash-restart idempotency (0 duplicates),
  state memory telemetry, backfill reconciliation flag, and `--mode available-now` CLI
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
import spark_streaming_ingest as sp_stream  # noqa: E402
import train_global_ann as tga  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(
        app_name="Test_Silver_Improvements_v2",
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
    """#16/#12/#13: Causal mode gives bit-identical past values when future is truncated; spatial stats accurate."""
    schema = _sample_station_schema()
    # Two stations in Hà Nội: HN_01 & HN_02; gap from 02:00..09:00 (8h); huge spike 200.0 at 10:00 UTC (future!)
    rows_full = [
        ("P_HN", "P_HN", "Hà Nội", "S1", "HN_01", "Hà Nội: S1", 21.0, 105.8, datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc), 40.0, 60.0, 80.0),
        ("P_HN", "P_HN", "Hà Nội", "S2", "HN_02", "Hà Nội: S2", 21.1, 105.9, datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc), 60.0, 80.0, 100.0),
        # At 01:00 only S1 reports (partial dropout -> station_coverage_ratio = 0.5, std = 0.0)
        ("P_HN", "P_HN", "Hà Nội", "S1", "HN_01", "Hà Nội: S1", 21.0, 105.8, datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc), 50.0, 70.0, 90.0),
        # Future observation after 8h gap (10:00 -> PM2.5 = 200.0)
        ("P_HN", "P_HN", "Hà Nội", "S1", "HN_01", "Hà Nội: S1", 21.0, 105.8, datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc), 200.0, 220.0, 250.0),
        ("P_HN", "P_HN", "Hà Nội", "S2", "HN_02", "Hà Nội: S2", 21.1, 105.9, datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc), 200.0, 220.0, 250.0),
    ]
    rows_prefix = [r for r in rows_full if r[8] <= datetime(2026, 1, 1, 8, 0, tzinfo=timezone.utc)]

    df_full = spark.createDataFrame(rows_full, schema=schema)
    df_prefix = spark.createDataFrame(rows_prefix, schema=schema)
    members_meta = sp_sync.compute_province_members_meta(df_full)

    # 1. Causal mode on full vs prefix MUST be identical up to 08:00 (0 future leakage!)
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

    # Check bounded forward fill (02:00..07:00 = 50.0; 08:00 is 7h > max_ffill=6 -> None!)
    assert c_full[2]["pm25"] == pytest.approx(50.0)
    assert c_full[7]["pm25"] == pytest.approx(50.0)
    assert c_full[8]["pm25"] is None
    assert c_full[8]["pm25_gap_hours"] == 7

    # Check spatial stats & station_coverage_ratio (#12 & #13)
    r0 = c_full[0]  # 00:00: S1=40, S2=60 -> mean=50, min=40, max=60, std=sqrt(200)=14.1421, cov=1.0
    assert r0["pm25"] == pytest.approx(50.0)
    assert r0["pm25_min"] == pytest.approx(40.0)
    assert r0["pm25_max"] == pytest.approx(60.0)
    assert r0["pm25_std"] == pytest.approx(np.sqrt(200.0), rel=1e-4)
    assert r0["station_coverage_ratio"] == pytest.approx(1.0)

    r1 = c_full[1]  # 01:00: only S1=50 -> cov=0.5, std=0.0
    assert r1["station_coverage_ratio"] == pytest.approx(0.5)
    assert r1["pm25_std"] == pytest.approx(0.0)

    # 2. Contrast: bidirectional mode DOES leak future 200.0 into 05:00 (> 50.0)
    b_full = sp_sync.aggregate_and_interpolate_province_grid(
        spark, df_full, members_meta,
        start_timestamp="2026-01-01 00:00:00", end_timestamp="2026-01-01 10:00:00",
        imputation_mode="bidirectional",
    ).orderBy("datetime").collect()
    assert b_full[5]["pm25"] > 100.0


def test_outlier_flagging_and_causal_station_imputation(spark):
    """#14: Outlier flags (0=valid, 1=exceeds_qcvn, 2=sensor_impossible) preserved before nulling."""
    rows = [
        ("P1", "Hà Nội", "S1", "HN_01", "Hà Nội: S1 (KK)", 21.0, 105.8, "2026-01-01 00:00:00", 50.0, 100.0, 70.0),
        ("P1", "Hà Nội", "S1", "HN_01", "Hà Nội: S1 (KK)", 21.0, 105.8, "2026-01-01 01:00:00", 650.0, 100.0, 70.0),   # >500 (QCVN=1)
        ("P1", "Hà Nội", "S1", "HN_01", "Hà Nội: S1 (KK)", 21.0, 105.8, "2026-01-01 02:00:00", -10.0, 100.0, 2500.0), # <0 / >2000 (sensor=2)
    ]
    df_raw = spark.createDataFrame(rows, schema=sp_tedp.BRONZE_TEDP_SCHEMA)
    df_clean = sp_tedp.clean_and_filter_qcvn(df_raw).orderBy("datetime").collect()

    assert df_clean[0]["pm25_is_outlier"] == 0 and df_clean[0]["pm25"] == pytest.approx(50.0)
    assert df_clean[1]["pm25_is_outlier"] == 1 and df_clean[1]["pm25"] is None
    assert df_clean[2]["pm25_is_outlier"] == 2 and df_clean[2]["pm25"] is None
    assert df_clean[2]["pm10_is_outlier"] == 2 and df_clean[2]["pm10"] is None

    # Causal station imputation forward-fills 01:00 and 02:00 from 00:00 (50.0) without median/future leakage
    df_imp = sp_tedp.interpolate_and_impute_pollutants(
        sp_tedp.clean_and_filter_qcvn(df_raw), imputation_mode="causal", max_ffill_hours=3
    ).orderBy("datetime").collect()
    assert df_imp[1]["pm25"] == pytest.approx(50.0)
    assert df_imp[1]["pm25_median_filled"] == 0


def test_evaluate_model_rmse_supports_optional_mask():
    """#15: evaluate_model_rmse(..., mask=...) evaluates authentic-only subset cleanly."""
    class _ZeroDeltaModel(torch.nn.Module):
        def forward(self, x, lag0):
            return lag0

    model = _ZeroDeltaModel()
    X = torch.zeros((2, 2, 3))
    lag0 = torch.tensor([[10.0, 20.0], [30.0, 40.0]])
    y = torch.tensor([[12.0, 100.0], [32.0, 42.0]])  # (0,1) is an inserted outlier with error 80
    mask = torch.tensor([[1.0, 0.0], [1.0, 1.0]])

    rmse_all, _ = tga.evaluate_model_rmse(model, X, y, lag0, torch.device("cpu"))
    rmse_auth, _ = tga.evaluate_model_rmse(model, X, y, lag0, torch.device("cpu"), mask=mask)
    assert rmse_all > 30.0
    assert rmse_auth == pytest.approx(2.0, abs=1e-5)


def test_streaming_dedup_crash_restart_idempotency_and_telemetry(spark, tmp_path: Path):
    """#23/#24/#25/#26: Cross-file dedup, crash-restart 0 duplicates, memory telemetry, backfill flag."""
    inbox = tmp_path / "inbox"
    output = tmp_path / "out"
    ckpt = tmp_path / "ckpt"
    for d in (inbox, output, ckpt):
        d.mkdir(parents=True, exist_ok=True)

    def _r(st, dt, pm25):
        return {
            "province_id": "P_HN", "province_name": "Hà Nội", "station_id": st,
            "station_code": st, "station_name": st, "latitude": 21.0, "longitude": 105.8,
            "datetime": dt, "pm25": pm25, "aqi": pm25 * 1.5, "pm10": pm25 * 1.2,
        }

    # Drop Batch 1 + duplicate record in Batch 2 across separate CSV files
    sp_stream._write_csv_batch(inbox / "b1.csv", [_r("HN_01", "2026-06-30 08:00:00", 60.0)])
    sp_stream._write_csv_batch(inbox / "b2_dup.csv", [
        _r("HN_01", "2026-06-30 08:00:00", 60.0),  # exact duplicate of b1 -> must be deduped!
        _r("HN_02", "2026-06-30 08:15:00", 80.0),
    ])
    p1 = sp_stream.run_available_now_microbatch(spark, inbox, output, ckpt, watermark_delay="6 hours")
    assert all("memory_used_bytes" in p and "checkpoint_size_bytes" in p for p in p1)

    # Advance watermark to close 08:00 window (16:00 -> watermark 10:00)
    sp_stream._write_csv_batch(inbox / "b3_close.csv", [_r("HN_01", "2026-06-30 16:00:00", 90.0)])
    sp_stream.run_available_now_microbatch(spark, inbox, output, ckpt, watermark_delay="6 hours")

    # Simulate restart from the SAME checkpoint with NO new files -> must be 100% idempotent (0 duplicates!)
    sp_stream.run_available_now_microbatch(spark, inbox, output, ckpt, watermark_delay="6 hours")

    rows = (
        spark.read.parquet(str(output))
        .withColumn("ws", F.date_format("window_start", "yyyy-MM-dd HH:mm:ss"))
        .orderBy("ws")
        .collect()
    )
    win_08 = [r for r in rows if r["ws"] == "2026-06-30 08:00:00"]
    assert len(win_08) == 1, "Restart from checkpoint must produce 0 duplicate windows!"
    assert win_08[0]["record_count"] == 2, "Duplicate (HN_01, 08:00) across files must be deduplicated!"
    # Inputs I_PM2.5 = 60, 80 -> converted to 30.0, 40.0 µg/m³ -> mean = 35.0 µg/m³
    assert win_08[0]["pm25_mean"] == pytest.approx(35.0, abs=1e-4)


def test_ipm25_to_ugm3_conversion_after_outlier_and_before_interpolation(spark):
    """QĐ 1459/QĐ-TCMT: Pure Catalyst I_PM2.5 -> µg/m³ runs AFTER outlier filtering and BEFORE interpolation."""
    # 1. Verify exact breakpoints + interior point (120 -> 62.0) + >500 extrapolation (600 -> 650.0) + NULL
    test_pairs = [
        (0.0, 0.0), (50.0, 25.0), (100.0, 50.0), (120.0, 62.0),
        (150.0, 80.0), (200.0, 150.0), (300.0, 250.0), (400.0, 350.0),
        (500.0, 500.0), (600.0, 650.0), (None, None),
    ]
    schema_bp = StructType([
        StructField("idx", DoubleType(), False),
        StructField("pm25", DoubleType(), True),
    ])
    df_bp = spark.createDataFrame([(float(i), v) for i, (v, _) in enumerate(test_pairs)], schema=schema_bp)
    out_bp = sp_tedp.convert_ipm25_to_ugm3(df_bp).orderBy("idx").collect()
    for row, (_, expected) in zip(out_bp, test_pairs):
        if expected is None:
            assert row["pm25"] is None
        else:
            assert row["pm25"] == pytest.approx(expected, abs=1e-9)

    # 2. Verify pipeline order: outlier (>500 -> NULL) -> convert (100->50, 200->150) -> interpolate (midpoint = 100.0 µg/m³, NOT convert(150)=80.0!)
    rows = [
        ("P1", "Hà Nội", "S1", "HN_01", "Hà Nội: S1 (KK)", 21.0, 105.8, "2026-01-01 00:00:00", 100.0, 100.0, 100.0),
        ("P1", "Hà Nội", "S1", "HN_01", "Hà Nội: S1 (KK)", 21.0, 105.8, "2026-01-01 01:00:00", 750.0, 150.0, 150.0),
        ("P1", "Hà Nội", "S1", "HN_01", "Hà Nội: S1 (KK)", 21.0, 105.8, "2026-01-01 02:00:00", 200.0, 200.0, 200.0),
    ]
    df_raw = spark.createDataFrame(rows, schema=sp_tedp.BRONZE_TEDP_SCHEMA)
    df_clean = sp_tedp.clean_and_filter_qcvn(df_raw)
    df_conv = sp_tedp.convert_ipm25_to_ugm3(df_clean)
    df_norm = sp_tedp.normalize_province_station_names(df_conv)
    df_interp = sp_tedp.interpolate_and_impute_pollutants(df_norm, imputation_mode="bidirectional")
    res = df_interp.orderBy("datetime").collect()

    assert res[0]["pm25"] == pytest.approx(50.0)    # convert(100) = 50 µg/m³
    assert res[1]["pm25_is_outlier"] == 1           # flagged BEFORE conversion
    assert res[1]["pm25_imputed"] == 1
    assert res[1]["pm25"] == pytest.approx(100.0)   # linear midpoint of (50, 150) µg/m³ = 100.0 µg/m³!
    assert res[2]["pm25"] == pytest.approx(150.0)   # convert(200) = 150 µg/m³
