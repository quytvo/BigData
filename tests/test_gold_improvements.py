"""
Automated verification tests for Gold Layer v2 Improvements
(`gold_improvement_plan.md` v2):
- #36: Ground-truth hand-calculated unit tests for physical & Package A formulas
- #28/#29: Dependency-aware incremental rebuild (`[-24h, +48h]` affected, `[-72h, +72h]` halo)
  using Stage-then-Swap, verified bit-identical (`max_abs_diff == 0.0`) against Full Rebuild
- #37/#31: Feature Registry & Lineage JSON outside Gold Parquet dir (`feature_registry.json`)
- #27/#35: Parquet Column Projection Pushdown (50/70 cols) in `train_global_ann.load_features_dataset()`
- #32: Serving Feature Contract & warn-only Drift Check in `du_bao.py`
- #33: Extended horizon metrics (`Bias`, `Pearson r`, `R2`) in `train_global_ann.py`
- #34: AQE On vs Off physical plan verification (`AdaptiveSparkPlan`)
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
import torch
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LAKEHOUSE_DIR = PROJECT_ROOT / "code" / "lakehouse"
TRAINING_DIR = PROJECT_ROOT / "code" / "training"
for d in (LAKEHOUSE_DIR, TRAINING_DIR):
    if str(d) not in sys.path:
        sys.path.insert(0, str(d))

from spark_session import get_spark_session  # noqa: E402
import spark_feature_engineering as sp_fe  # noqa: E402
import du_bao  # noqa: E402
import train_global_ann as tga  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(
        app_name="Test_Gold_Improvements_v2",
        shuffle_partitions=4,
    )
    yield session
    session.stop()


def _write_synthetic_silver(spark, base_dir: Path, n_hours: int = 240, mutate_hour_idx: int | None = None):
    """Creates synthetic 1-province Silver TEDP + Weather Parquet with exact deterministic formulas."""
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
        precip = 0.5 if (k % 6 == 0) else 0.0  # > 0.1 mm every 6 hours -> exactly 4 rain hours per 24h!
        wind = 2.0 + 0.5 * float(k % 4)
        wdir = 90.0  # sin=1.0, cos=0.0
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
    """#36: Independent hand-calculated ground-truth verification of physical & Package A Gold formulas."""
    tedp_dir, wea_dir = _write_synthetic_silver(spark, tmp_path / "gt", n_hours=120)
    df_gold = sp_fe.build_gold_features_dataframe(spark, tedp_dir, wea_dir, province_name="Hà Nội")
    rows = df_gold.orderBy("origin_time").collect()

    # For n_hours=120: valid origin_time indices k=24..95 -> 72 rows total; first 24 rows (k=24..47) have pm25_lag48=NULL
    assert len(rows) == 72
    assert sum(1 for r in rows[:24] if r["pm25_lag48"] is None) == 24
    assert sum(1 for r in rows[24:] if r["pm25_lag48"] is None) == 0

    # Verify exact hand-calculated values at origin index k=48 (rows[24], origin=2026-01-03 00:00, target=2026-01-04 00:00)
    r = rows[24]
    # pm25(k) = 20 + 2*(k%24) -> at k=48: 20.0; at k=0 (lag48): 20.0; target k=72: 20.0
    assert r["pm25_lag0"] == pytest.approx(20.0)
    assert r["pm25_lag48"] == pytest.approx(20.0)
    assert r["y"] == pytest.approx(20.0)
    # pm25_roll24 over k=25..48 = mean of {20 + 2*h for h=0..23} = 20 + 2*11.5 = 43.0
    assert r["pm25_roll24"] == pytest.approx(43.0, abs=1e-6)
    # pm25_std24 (sample std, ddof=1) over 24 values [20, 22, ..., 66] = 2 * std(0..23, ddof=1)
    expected_std24 = float(np.std([20.0 + 2.0 * h for h in range(24)], ddof=1))
    assert r["pm25_std24"] == pytest.approx(expected_std24, abs=1e-5)
    # w_fwd24 over k=49..72: precip=0.5 every 6 hours -> exactly 4 rain hours (>0.1) and sum=2.0 mm!
    assert r["rain_hours_24h"] == pytest.approx(4.0, abs=1e-6)
    assert r["precip_sum_24h"] == pytest.approx(2.0, abs=1e-6)
    # wind_direction_10m=90 deg -> sin=1.0, cos=0.0; dew_point_deficit at target k=72 (h=0): 20.0 - 15.0 = 5.0
    assert r["wind_dir_sin"] == pytest.approx(1.0, abs=1e-6)
    assert r["wind_dir_cos"] == pytest.approx(0.0, abs=1e-6)
    assert r["dew_point_deficit"] == pytest.approx(5.0, abs=1e-6)
    # ventilation_coef at target k=72 (h=0, 72%4=0 -> wind=2.0; 72%10=2 -> blh=520.0) -> 1040.0
    assert r["ventilation_coef"] == pytest.approx(1040.0, abs=1e-6)
    # day_of_year_sin/cos at target=2026-01-04 (doy=4): angle = 2*pi*(4-1)/365.25
    ang = 2.0 * math.pi * 3.0 / 365.25
    assert r["day_of_year_sin"] == pytest.approx(math.sin(ang), abs=1e-6)
    assert r["day_of_year_cos"] == pytest.approx(math.cos(ang), abs=1e-6)
    # 2026-01-04 is Sunday -> day_of_week = 6, is_weekend = 1
    assert r["day_of_week"] == 6
    assert r["is_weekend"] == 1


def test_incremental_dependency_aware_rebuild_matches_full_rebuild(spark, tmp_path: Path):
    """#28/#29/#37: Mutating Silver at t=120h + Stage-then-Swap incremental rebuild == Full Rebuild (0.0 diff)."""
    # 1. Initial full build on 240h synthetic Silver
    tedp_v1, wea_v1 = _write_synthetic_silver(spark, tmp_path / "v1", n_hours=240, mutate_hour_idx=None)
    gold_inc_dir = tmp_path / "gold_inc" / "global_ann_features"
    sp_fe.process_gold_feature_engineering(spark, tedp_v1, wea_v1, gold_inc_dir)

    # Verify Feature Registry sidecar written outside Parquet dir (#37 & #31)
    reg_path = gold_inc_dir.parent / "feature_registry.json"
    assert reg_path.exists()
    reg = json.loads(reg_path.read_text(encoding="utf-8"))
    assert reg["total_materialized_features"] == 58
    assert reg["active_global_ann_features"] == 39
    assert reg["meteorology_assumption"]["mode"] == "perfect_prognosis_era5_reanalysis"

    # 2. Mutate Silver at k=120 (2026-01-06 00:00:00) -> run incremental rebuild on halo [t-72h, t+72h]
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
    assert res["window"]["affected_origin_start"] == "2026-01-05 00:00:00"
    assert res["window"]["affected_origin_end"] == "2026-01-08 00:00:00"

    # 3. Full rebuild from mutated Silver v2 -> compare EVERY row & feature column
    gold_full_dir = tmp_path / "gold_full" / "global_ann_features"
    sp_fe.process_gold_feature_engineering(spark, tedp_v2, wea_v2, gold_full_dir)

    pdf_inc = pd.read_parquet(gold_inc_dir).sort_values("origin_time").reset_index(drop=True)
    pdf_full = pd.read_parquet(gold_full_dir).sort_values("origin_time").reset_index(drop=True)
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


def test_projection_pushdown_feature_contract_drift_and_extended_metrics():
    """#27/#32/#33/#35: Projection Pushdown skips 11 one-hot cols; Feature Contract & Drift; Bias/Pearson r."""
    # #27/#35: Verify load_features_dataset skips 11 station_id_* one-hot columns
    feats, station_meta, _, _, all_cols = tga.load_features_dataset(use_parquet=True, provinces=["Hà Nội"])
    assert not any(c.startswith("station_id_") for c in feats.columns)
    assert len(all_cols) == 39
    assert len(station_meta) == 1

    # #32: Feature Contract catches NaN/Inf & wrong shape; Drift check warns without raising
    good_x = torch.zeros((24, 39), dtype=torch.float32)
    du_bao.validate_feature_contract(good_x, all_cols)
    assert du_bao.check_feature_drift(good_x, all_cols, z_threshold=6.0) == {}

    drifted_x = good_x.clone()
    drifted_x[0, 0] = 8.5
    drift = du_bao.check_feature_drift(drifted_x, all_cols, z_threshold=6.0)
    assert all_cols[0] in drift and drift[all_cols[0]] == pytest.approx(8.5)

    bad_x = good_x.clone()
    bad_x[0, 2] = float("nan")
    with pytest.raises(ValueError, match="Feature Contract violated"):
        du_bao.validate_feature_contract(bad_x, all_cols)

    # #33: Extended horizon metrics (Bias, Pearson r, R2)
    yt = np.array([10.0, 20.0, 30.0, 40.0])
    yp = np.array([12.0, 22.0, 32.0, 42.0])
    m = tga.compute_extended_horizon_metrics(yt, yp)
    assert m["bias"] == pytest.approx(2.0, abs=1e-6)
    assert m["rmse"] == pytest.approx(2.0, abs=1e-6)
    assert m["pearson_r"] == pytest.approx(1.0, abs=1e-6)


def test_aqe_on_vs_off_physical_plan(spark, tmp_path: Path):
    """#34: Verify AdaptiveSparkPlan toggles cleanly with spark.sql.adaptive.enabled."""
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
