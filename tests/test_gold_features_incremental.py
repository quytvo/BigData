"""Gold Feature Store, Physical Formulas & Dependency-Aware Incremental Rebuild Suite.

Verifies:
- Hand-calculated ground-truth physical and meteorological window formulas (lags, rolling stats,
  ventilation coefficient, dew-point deficit, precipitation accumulation, cyclic calendar encodings).
- Dependency-aware incremental rebuild (`[-24h, +48h]` affected window with `[-72h, +72h]` halo)
  using Stage-then-Swap, verified bit-identical against a full rebuild, plus `feature_registry.json`.
- Parquet Column Projection Pushdown (skipping unused one-hot station columns) and extended horizon
  evaluation metrics (`Bias`, `RMSE`, `Pearson r`) in `train_global_ann.py`.
- Adaptive Query Execution (`AdaptiveSparkPlan`) physical plan verification.
"""

from __future__ import annotations

import json
import math
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LAKEHOUSE_DIR = PROJECT_ROOT / "code" / "lakehouse"
TRAINING_DIR = PROJECT_ROOT / "code" / "training"
for d in (LAKEHOUSE_DIR, TRAINING_DIR):
    if str(d) not in sys.path:
        sys.path.insert(0, str(d))

from spark_session import get_spark_session  # noqa: E402
import spark_feature_engineering as sp_fe  # noqa: E402
import train_global_ann as tga  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(
        app_name="Test_Gold_Features_Incremental",
        shuffle_partitions=4,
    )
    yield session
    session.stop()


def _write_synthetic_silver(spark, base_dir: Path, n_hours: int = 240, mutate_hour_idx: int | None = None):
    """Creates synthetic 1-province Silver TEDP + Weather Parquet with deterministic formulas."""
    tedp_dir = base_dir / "silver_tedp"
    wea_dir = base_dir / "silver_weather"

    t0 = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    tedp_rows = []
    wea_rows = []
    for k in range(n_hours):
        dt = t0 + timedelta(hours=k)
        pm25 = 20.0 + float(k % 24) * 2.0 + (100.0 if (mutate_hour_idx is not None and k == mutate_hour_idx) else 0.0)
        pm10 = pm25 * 1.5
        aqi = pm25 * 2.0
        temp = 20.0 + 0.1 * float(k % 24)
        dew = 15.0 + 0.05 * float(k % 24)
        rh = 70.0 + float(k % 10)
        pres = 1010.0 + 0.2 * float(k % 12)
        precip = 0.5 if (k % 6 == 0) else 0.0
        wind = 2.0 + 0.5 * float(k % 4)
        wdir = 90.0
        blh = 500.0 + 10.0 * float(k % 10)

        tedp_rows.append((
            "28429342215451431160939106671", "Hà Nội",
            "28429342215451431160939106671", "PROV_HA_NOI", "Hà Nội: Synthetic",
            21.0, 105.85, dt, pm25, aqi, pm10,
        ))
        wea_rows.append((
            "Hà Nội", dt, temp, rh, dew, pres, precip, wind, wdir, blh,
        ))

    tedp_schema = StructType([
        StructField("province_id", StringType(), False),
        StructField("province_name", StringType(), False),
        StructField("station_id", StringType(), False),
        StructField("station_code", StringType(), False),
        StructField("station_name", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("datetime", TimestampType(), False),
        StructField("pm25", DoubleType(), False),
        StructField("aqi", DoubleType(), False),
        StructField("pm10", DoubleType(), False),
    ])
    wea_schema = StructType([
        StructField("province_name", StringType(), False),
        StructField("datetime", TimestampType(), False),
        StructField("temperature_2m", DoubleType(), False),
        StructField("relative_humidity_2m", DoubleType(), False),
        StructField("dew_point_2m", DoubleType(), False),
        StructField("surface_pressure", DoubleType(), False),
        StructField("precipitation", DoubleType(), False),
        StructField("wind_speed_10m", DoubleType(), False),
        StructField("wind_direction_10m", DoubleType(), False),
        StructField("boundary_layer_height", DoubleType(), False),
    ])

    spark.createDataFrame(tedp_rows, schema=tedp_schema).write.mode("overwrite").partitionBy("province_name").parquet(str(tedp_dir))
    spark.createDataFrame(wea_rows, schema=wea_schema).write.mode("overwrite").partitionBy("province_name").parquet(str(wea_dir))
    return tedp_dir, wea_dir


def test_ground_truth_hand_calculated_gold_formulas(spark, tmp_path: Path):
    """Independent hand-calculated ground-truth verification of physical & meteorological Gold formulas."""
    tedp_dir, wea_dir = _write_synthetic_silver(spark, tmp_path / "gt", n_hours=120)
    df_gold = sp_fe.build_gold_features_dataframe(spark, tedp_dir, wea_dir, province_name="Hà Nội")
    rows = df_gold.orderBy("origin_time").collect()

    assert len(rows) == 72
    assert sum(1 for r in rows[:24] if r["pm25_lag48"] is None) == 24
    assert sum(1 for r in rows[24:] if r["pm25_lag48"] is None) == 0

    r = rows[24]
    assert r["pm25_lag0"] == pytest.approx(20.0)
    assert r["pm25_lag48"] == pytest.approx(20.0)
    assert r["y"] == pytest.approx(20.0)
    assert r["pm25_roll24"] == pytest.approx(43.0, abs=1e-6)
    expected_std24 = float(np.std([20.0 + 2.0 * h for h in range(24)], ddof=1))
    assert r["pm25_std24"] == pytest.approx(expected_std24, abs=1e-5)
    assert r["rain_hours_24h"] == pytest.approx(4.0, abs=1e-6)
    assert r["precip_sum_24h"] == pytest.approx(2.0, abs=1e-6)
    assert r["wind_dir_sin"] == pytest.approx(1.0, abs=1e-6)
    assert r["wind_dir_cos"] == pytest.approx(0.0, abs=1e-6)
    assert r["dew_point_deficit"] == pytest.approx(5.0, abs=1e-6)
    assert r["ventilation_coef"] == pytest.approx(1040.0, abs=1e-6)
    ang = 2.0 * math.pi * 3.0 / 365.25
    assert r["day_of_year_sin"] == pytest.approx(math.sin(ang), abs=1e-6)
    assert r["day_of_year_cos"] == pytest.approx(math.cos(ang), abs=1e-6)
    assert r["day_of_week"] == 6
    assert r["is_weekend"] == 1


def test_incremental_dependency_aware_rebuild_matches_full_rebuild(spark, tmp_path: Path):
    """Mutating Silver at t=120h + Delta ACID replaceWhere incremental rebuild == Full Rebuild + Time Travel v0."""
    from delta_io import is_delta_table, read_lakehouse_pandas

    tedp_v1, wea_v1 = _write_synthetic_silver(spark, tmp_path / "v1", n_hours=240, mutate_hour_idx=None)
    gold_inc_dir = tmp_path / "gold_inc" / "global_ann_features"
    sp_fe.process_gold_feature_engineering(spark, tedp_v1, wea_v1, gold_inc_dir)
    assert is_delta_table(gold_inc_dir)

    reg_path = gold_inc_dir.parent / "feature_registry.json"
    assert reg_path.exists()
    reg = json.loads(reg_path.read_text(encoding="utf-8"))
    assert reg["table_format"] == "delta"
    assert reg["total_materialized_features"] == 58
    assert reg["active_global_ann_features"] == 39
    assert reg["meteorology_assumption"]["mode"] == "perfect_prognosis_era5_reanalysis"

    tedp_v2, wea_v2 = _write_synthetic_silver(spark, tmp_path / "v2", n_hours=240, mutate_hour_idx=120)
    changed_ts = "2026-01-06 00:00:00"
    res = sp_fe.rebuild_gold_incremental_province(
        spark=spark,
        silver_tedp_dir=tedp_v2,
        silver_weather_dir=wea_v2,
        output_dir=gold_inc_dir,
        province_name="Hà Nội",
        changed_start=changed_ts,
        changed_end=changed_ts,
    )
    assert res["table_format"] == "delta"
    assert res["delta_version"] == 1
    assert res["window"]["affected_origin_start"] == "2026-01-05 00:00:00"
    assert res["window"]["affected_origin_end"] == "2026-01-08 00:00:00"

    gold_full_dir = tmp_path / "gold_full" / "global_ann_features"
    sp_fe.process_gold_feature_engineering(spark, tedp_v2, wea_v2, gold_full_dir)

    pdf_inc = read_lakehouse_pandas(gold_inc_dir).sort_values("origin_time").reset_index(drop=True)
    pdf_full = read_lakehouse_pandas(gold_full_dir).sort_values("origin_time").reset_index(drop=True)
    assert len(pdf_inc) == len(pdf_full)
    check_cols = ["y", "pm25_lag0", "pm25_lag24", "pm25_lag48", "pm25_roll6", "pm25_roll24", "pm25_std24", "blh_mean_24h"]
    for col in check_cols:
        np.testing.assert_allclose(
            pdf_inc[col].to_numpy(dtype=np.float64),
            pdf_full[col].to_numpy(dtype=np.float64),
            rtol=0.0,
            atol=1e-9,
            equal_nan=True,
        )

    # Verify Delta Time Travel (versionAsOf=0 recovers pre-mutation pm25_lag0=20.0 vs v1=120.0)
    v0_row = (
        spark.read.format("delta").option("versionAsOf", 0).load(str(gold_inc_dir))
        .filter("origin_time = timestamp('2026-01-06 00:00:00')")
        .select("pm25_lag0")
        .collect()[0]
    )
    v1_row = (
        spark.read.format("delta").option("versionAsOf", 1).load(str(gold_inc_dir))
        .filter("origin_time = timestamp('2026-01-06 00:00:00')")
        .select("pm25_lag0")
        .collect()[0]
    )
    assert float(v0_row["pm25_lag0"]) == pytest.approx(20.0, abs=1e-6)
    assert float(v1_row["pm25_lag0"]) == pytest.approx(120.0, abs=1e-6)


def test_projection_pushdown_and_extended_horizon_metrics():
    """Parquet Column Projection Pushdown skips 11 one-hot columns; extended horizon metrics accurate."""
    feats, station_meta, _, _, all_cols = tga.load_features_dataset(use_parquet=True, provinces=["Hà Nội"])
    assert not any(c.startswith("station_id_") for c in feats.columns)
    assert len(all_cols) == 39
    assert len(station_meta) == 1

    yt = np.array([10.0, 20.0, 30.0, 40.0])
    yp = np.array([12.0, 22.0, 32.0, 42.0])
    m = tga.compute_extended_horizon_metrics(yt, yp)
    assert m["bias"] == pytest.approx(2.0, abs=1e-6)
    assert m["rmse"] == pytest.approx(2.0, abs=1e-6)
    assert m["pearson_r"] == pytest.approx(1.0, abs=1e-6)


def test_aqe_on_vs_off_physical_plan(spark, tmp_path: Path):
    """Verify AdaptiveSparkPlan toggles cleanly with spark.sql.adaptive.enabled."""
    tedp_dir, wea_dir = _write_synthetic_silver(spark, tmp_path / "aqe", n_hours=96)
    prev_aqe = spark.conf.get("spark.sql.adaptive.enabled", "true")
    try:
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        df_on = sp_fe.build_gold_features_dataframe(spark, tedp_dir, wea_dir, province_name="Hà Nội")
        plan_on = df_on._jdf.queryExecution().executedPlan().toString()
        assert "AdaptiveSparkPlan" in plan_on

        spark.conf.set("spark.sql.adaptive.enabled", "false")
        df_off = sp_fe.build_gold_features_dataframe(spark, tedp_dir, wea_dir, province_name="Hà Nội")
        plan_off = df_off._jdf.queryExecution().executedPlan().toString()
        assert "AdaptiveSparkPlan" not in plan_off
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", prev_aqe)
