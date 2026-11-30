"""Tier 3 pairwise cross-feature E2E tests covering all F1-F8 combinations (10 tests)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import torch

from tests.e2e_era5.conftest import (
    E2E_CANONICAL_49_FEATURES,
    E2E_CORE9_GOLD_ROWS,
    E2E_CORE9_SILVER_ROWS,
    E2E_GOLD_ROWS,
    E2E_PROVINCE_COUNT,
    E2E_PROVINCE_NAMES,
    E2E_PROVINCE_SPECS,
    E2E_SILVER_ROWS,
    E2E_WEATHER_COLS,
    Era5Paths,
    assert_not_f7_subprocess,
    collect_era5_nc_inventory,
    extract_era5_weather_at_points,
    read_parquet_table_pyarrow,
)

pytestmark = pytest.mark.tier3


def test_t3_f1_f2_tedp_window_matches_era5_utc_span(era5_paths: Era5Paths) -> None:
    """T3-01 (F1 x F2): Verify TEDP local [min, max] - 7h equals ERA5 NetCDF UTC [min, max]."""
    tedp_dt = pd.to_datetime(
        pd.read_csv(era5_paths.cleaned_tedp_province_csv, usecols=["datetime"])["datetime"]
    )
    tedp_utc_min = tedp_dt.min() - pd.Timedelta(hours=7)
    tedp_utc_max = tedp_dt.max() - pd.Timedelta(hours=7)

    inv = collect_era5_nc_inventory(era5_paths.bronze_era5_dir)
    for var_key, tset in inv["var_times"].items():
        assert len(tset) > 0, f"Empty UTC timestamps for {var_key}"
        nc_min = pd.Timestamp(min(tset))
        nc_max = pd.Timestamp(max(tset))
        assert nc_min <= tedp_utc_min, f"{var_key} NetCDF UTC min {nc_min} > TEDP UTC min {tedp_utc_min}"
        assert nc_max >= tedp_utc_max, f"{var_key} NetCDF UTC max {nc_max} < TEDP UTC max {tedp_utc_max}"


def test_t3_f2_f3_netcdf_to_weather_csv_end_to_end_derivation(era5_paths: Era5Paths) -> None:
    """T3-02 (F2 x F3): Verify fresh NetCDF extraction reproduces weather CSV across sample days & all 11 provs."""
    sample_times = [
        pd.Timestamp("2024-02-29 12:00:00"),
        pd.Timestamp("2025-04-10 03:00:00"),
        pd.Timestamp("2026-06-29 21:00:00"),
    ]
    oracle = extract_era5_weather_at_points(
        era5_paths.bronze_era5_dir, E2E_PROVINCE_SPECS, target_local_times=sample_times
    )
    csv_df = pd.read_csv(
        era5_paths.weather_province_csv,
        usecols=["province_name", "datetime", *E2E_WEATHER_COLS],
        parse_dates=["datetime"],
    )
    merged = oracle.merge(
        csv_df[csv_df["datetime"].isin(sample_times)],
        on=["province_name", "datetime"],
        suffixes=("_oracle", "_csv"),
    )
    assert len(merged) == len(sample_times) * E2E_PROVINCE_COUNT
    for col in ("temperature_2m", "dew_point_2m", "surface_pressure", "precipitation", "wind_speed_10m", "boundary_layer_height"):
        max_diff = float(np.max(np.abs(merged[f"{col}_oracle"] - merged[f"{col}_csv"])))
        assert max_diff < 1e-2, f"F2->F3 mismatch on {col}: {max_diff}"
    rh_diff = float(np.max(np.abs(merged["relative_humidity_2m_oracle"] - merged["relative_humidity_2m_csv"])))
    assert rh_diff < 0.5, f"F2->F3 RH mismatch: {rh_diff}"


def test_t3_f1_f3_station_coords_and_time_keys_align_1_to_1(era5_paths: Era5Paths) -> None:
    """T3-03 (F1 x F3): Verify cleaned TEDP CSV and ERA5 weather CSV join 1-to-1 on 240,768 keys & centroids."""
    key_cols = ["station_id", "station_code", "province_name", "datetime", "latitude", "longitude"]
    tedp = pd.read_csv(era5_paths.cleaned_tedp_province_csv, usecols=key_cols, dtype={"station_id": str, "station_code": str})
    wea = pd.read_csv(era5_paths.weather_province_csv, usecols=key_cols, dtype={"station_id": str, "station_code": str})

    assert len(tedp) == len(wea) == E2E_SILVER_ROWS
    tedp = tedp.sort_values(["province_name", "datetime"]).reset_index(drop=True)
    wea = wea.sort_values(["province_name", "datetime"]).reset_index(drop=True)

    for col in ("station_id", "station_code", "province_name", "datetime"):
        assert (tedp[col] == wea[col]).all(), f"Key misalignment on '{col}'"
    assert float(np.max(np.abs(tedp["latitude"] - wea["latitude"]))) < 1e-6
    assert float(np.max(np.abs(tedp["longitude"] - wea["longitude"]))) < 1e-6


def test_t3_f3_f4_weather_csv_to_silver_and_gold_thermo_propagation(era5_paths: Era5Paths) -> None:
    """T3-04 (F3 x F4): Verify weather CSV -> Silver weather -> Gold t+24h weather & 8 thermo features."""
    silver_wea = read_parquet_table_pyarrow(
        era5_paths.silver_weather_dir,
        province_name="Hà Nội",
        columns=["datetime", "weather_source", *E2E_WEATHER_COLS],
    ).sort_values("datetime").reset_index(drop=True)
    assert set(silver_wea["weather_source"].unique()) == {"era5_cds"}

    gold_cols = [
        "origin_time",
        "target_time",
        *E2E_WEATHER_COLS,
        "wind_dir_sin",
        "wind_dir_cos",
        "dew_point_deficit",
        "ventilation_coef",
        "temp_diff_24h",
        "pressure_diff_24h",
        "pblh_diff_24h",
        "precip_sum_24h",
    ]
    gold_hn = read_parquet_table_pyarrow(
        era5_paths.gold_features_dir, province_name="Hà Nội", columns=gold_cols
    ).sort_values("origin_time").reset_index(drop=True)

    joined_tgt = gold_hn.merge(silver_wea, left_on="target_time", right_on="datetime", suffixes=("_gold", "_sil"))
    assert len(joined_tgt) == len(gold_hn)
    for col in E2E_WEATHER_COLS:
        diff = float(np.max(np.abs(joined_tgt[f"{col}_gold"] - joined_tgt[f"{col}_sil"])))
        assert diff < 1e-5, f"Gold t+24h '{col}' diverges from Silver weather: {diff}"

    assert float(np.max(np.abs(joined_tgt["wind_dir_sin"] - np.sin(np.deg2rad(joined_tgt["wind_direction_10m_gold"]))))) < 1e-5
    assert float(np.max(np.abs(joined_tgt["wind_dir_cos"] - np.cos(np.deg2rad(joined_tgt["wind_direction_10m_gold"]))))) < 1e-5
    assert float(np.max(np.abs(joined_tgt["dew_point_deficit"] - (joined_tgt["temperature_2m_gold"] - joined_tgt["dew_point_2m_gold"])))) < 1e-5
    assert float(np.max(np.abs(joined_tgt["ventilation_coef"] - (joined_tgt["wind_speed_10m_gold"] * joined_tgt["boundary_layer_height_gold"])))) < 1e-3

    sil_precip = silver_wea.set_index("datetime")["precipitation"]
    fwd_precip_24h = sil_precip.iloc[::-1].rolling(24, min_periods=24).sum().iloc[::-1].shift(-1)
    expected_precip_24h = fwd_precip_24h.loc[gold_hn["origin_time"]].to_numpy(dtype=np.float64)
    assert float(np.max(np.abs(gold_hn["precip_sum_24h"].to_numpy(dtype=np.float64) - expected_precip_24h))) < 1e-4

    joined_orig = joined_tgt.merge(
        silver_wea[["datetime", "temperature_2m", "surface_pressure", "boundary_layer_height"]],
        left_on="origin_time",
        right_on="datetime",
        suffixes=("", "_orig"),
    )
    assert float(np.max(np.abs(joined_orig["temp_diff_24h"] - (joined_orig["temperature_2m_gold"] - joined_orig["temperature_2m"])))) < 1e-5
    assert float(np.max(np.abs(joined_orig["pressure_diff_24h"] - (joined_orig["surface_pressure_gold"] - joined_orig["surface_pressure"])))) < 1e-5
    assert float(np.max(np.abs(joined_orig["pblh_diff_24h"] - (joined_orig["boundary_layer_height_gold"] - joined_orig["boundary_layer_height"])))) < 1e-5


def test_t3_f1_f4_tedp_to_silver_and_gold_lags_alignment(era5_paths: Era5Paths) -> None:
    """T3-05 (F1 x F4): Verify TEDP CSV -> Silver tedp_province -> Gold lags/rolling/target y parity."""
    silver_tedp = read_parquet_table_pyarrow(
        era5_paths.silver_province_dir,
        province_name="HCM",
        columns=["datetime", "pm25", "pm10", "aqi"],
    ).sort_values("datetime").reset_index(drop=True)

    gold_hcm = read_parquet_table_pyarrow(
        era5_paths.gold_features_dir,
        province_name="HCM",
        columns=["origin_time", "target_time", "y", "pm25_lag0", "pm25_lag24", "pm25_roll6", "pm10_lag0", "aqi_lag0"],
    ).sort_values("origin_time").reset_index(drop=True)

    # Check y == silver.pm25(target_time)
    m_tgt = gold_hcm.merge(silver_tedp[["datetime", "pm25"]], left_on="target_time", right_on="datetime")
    assert float(np.max(np.abs(m_tgt["y"] - m_tgt["pm25"]))) < 1e-5

    # Check lag0 & lag24 & roll6 against Silver series
    s_series = silver_tedp.set_index("datetime")["pm25"]
    assert float(np.max(np.abs(gold_hcm["pm25_lag0"] - s_series.loc[gold_hcm["origin_time"]].to_numpy()))) < 1e-5
    assert float(np.max(np.abs(gold_hcm["pm25_lag24"] - s_series.loc[gold_hcm["origin_time"] - pd.Timedelta(hours=24)].to_numpy()))) < 1e-5
    roll6_ref = s_series.rolling(6, min_periods=6).mean().loc[gold_hcm["origin_time"]].to_numpy()
    assert float(np.max(np.abs(gold_hcm["pm25_roll6"] - roll6_ref))) < 1e-5


@pytest.mark.slow_cli
def test_t3_f4_f5_gold_parquet_loader_matches_checkpoint_and_silver_pruning(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T3-06 (F4 x F5): Verify train_global_ann.load_features_dataset Parquet==CSV and matches checkpoint 49 cols."""
    ckpt = torch.load(era5_paths.best_ann_model_pt, map_location="cpu", weights_only=False)
    assert list(ckpt["all_feature_cols"]) == E2E_CANONICAL_49_FEATURES

    training_dir = str(era5_paths.code_dir / "training")
    probe = tmp_path / "probe_f4_f5.py"
    probe.write_text(
        f"""
import sys
import numpy as np
sys.path.insert(0, r"{training_dir}")
import train_global_ann as tga

feats_pq, meta_pq, _, _, cols_pq = tga.load_features_dataset(use_parquet=True)
feats_csv, meta_csv, _, _, cols_csv = tga.load_features_dataset(use_parquet=False)
assert len(feats_pq) == {E2E_GOLD_ROWS}
assert len(feats_csv) == {E2E_GOLD_ROWS}
assert cols_pq == cols_csv == {E2E_CANONICAL_49_FEATURES!r}

a = feats_pq.sort_values(["province_name", "origin_time"]).reset_index(drop=True)
b = feats_csv.sort_values(["province_name", "origin_time"]).reset_index(drop=True)
for c in ["y"] + cols_pq[:15]:
    diff = float(np.max(np.abs(a[c].to_numpy(dtype=np.float64) - b[c].to_numpy(dtype=np.float64))))
    assert diff < 1e-4, f"Mismatch on {{c}}: {{diff}}"
print("F4_F5_PARITY_OK")
""",
        encoding="utf-8",
    )
    proc = subprocess.run([sys.executable, str(probe)], capture_output=True, text=True, timeout=240)
    assert proc.returncode == 0 and "F4_F5_PARITY_OK" in proc.stdout, (
        f"F4xF5 loader parity failed:\n{proc.stdout}\n{proc.stderr}"
    )


def test_t3_f5_f6_workload_ann_9_provinces_matches_silver_and_training_arch(
    era5_paths: Era5Paths,
) -> None:
    """T3-07 (F5 x F6): Verify workload_profile 9 provinces propagate identically into ANN reduce & storage 1x."""
    wp = pd.read_csv(era5_paths.workload_profile_csv)
    sb = pd.read_csv(era5_paths.storage_benchmark_csv)
    ckpt = torch.load(era5_paths.best_ann_model_pt, map_location="cpu", weights_only=False)

    maps = wp[wp["task_stage"] == "MAP_DATA_PREP"]
    ann = wp[wp["task_stage"] == "REDUCE_ANN_FULL_TRAIN"].iloc[0]
    wp_provs = set(maps["province_name"])
    assert len(wp_provs) == 9 and "Hà Nội" in wp_provs
    assert wp_provs < {row["province_name"] for row in ckpt["station_meta"]}
    assert int(ann["input_rows"]) == E2E_CORE9_GOLD_ROWS

    sb_1x = sb[sb["scale"] == "1x"]
    assert (sb_1x["row_count"] == E2E_CORE9_SILVER_ROWS).all()
    for s in sb_1x["selected_provinces"]:
        assert set(s.split("|")) == wp_provs


def test_t3_f4_f6_bronze_silver_gold_sizes_feed_cloudsim_and_clo5(
    era5_paths: Era5Paths,
) -> None:
    """T3-08 (F4 x F6): Verify Bronze/Silver/Gold physical byte sizes reconcile with CloudSim & CLO5 tables."""
    sim_dir = str(era5_paths.code_dir / "simulation")
    if sim_dir not in sys.path:
        sys.path.insert(0, sim_dir)
    import analyze_cloud_costs as acc

    bronze_bytes = acc.bytes_under(era5_paths.bronze_tedp_monthly_dir) + acc.bytes_under(era5_paths.bronze_era5_dir)
    assert bronze_bytes > 0

    life = pd.read_csv(era5_paths.storage_lifecycle_csv)
    warm_1x = life[(life["scale"] == "1x") & (life["class_name"] == "Warm Nearline")].iloc[0]
    assert float(warm_1x["size_gb"]) == pytest.approx(bronze_bytes / 1e9, rel=1e-4)

    spark_bench = pd.read_csv(era5_paths.spark_storage_benchmark_csv)
    assert int(spark_bench[spark_bench["scale"] == "1x"]["row_count"].iloc[0]) == E2E_SILVER_ROWS


@pytest.mark.slow_cli
def test_t3_f5_f7_pytest_import_of_training_modules_preserves_io(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T3-09 (F5 x F7): Verify importing common, train_global_ann, du_bao in pytest preserves stdout & Step 4 passes."""
    assert_not_f7_subprocess()
    training_dir = str(era5_paths.code_dir / "training")
    probe = tmp_path / "test_io_safety.py"
    probe.write_text(
        f"""
import sys
sys.path.insert(0, r"{training_dir}")
import common
import train_global_ann
import du_bao

def test_training_imports_preserve_capture():
    print("IO_CAPTURE_ALIVE")
    assert hasattr(du_bao, "run_forecast_for_province")
""",
        encoding="utf-8",
    )
    p1 = subprocess.run([sys.executable, "-m", "pytest", str(probe), "-s"], capture_output=True, text=True, timeout=90)
    assert p1.returncode == 0 and "IO_CAPTURE_ALIVE" in p1.stdout, f"Import corrupted pytest IO:\n{p1.stdout}\n{p1.stderr}"

    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    p2 = subprocess.run(
        [sys.executable, "-m", "pytest", "tests/test_step4_adversarial.py", "tests/test_step4_challenger2_adversarial.py", "-q"],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=240,
    )
    assert p2.returncode == 0, f"Step 4 tests failed:\n{p2.stdout}\n{p2.stderr}"


@pytest.mark.slow_cli
def test_t3_f6_f7_f8_benchmark_metrics_tests_and_docs_consistent(era5_paths: Era5Paths) -> None:
    """T3-10 (F6 x F7 x F8): Verify benchmark CSVs, Step 5/CloudSim tests, and changelog/CLO5 docs agree."""
    assert_not_f7_subprocess()
    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "tests/test_step5_benchmark_docker.py", "tests/test_cloudsim_benchmark.py", "-q"],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=240,
    )
    assert proc.returncode == 0, f"Step 5 / CloudSim tests failed:\n{proc.stdout}\n{proc.stderr}"

    comp = pd.read_csv(era5_paths.cost_comparison_csv)
    one_x_single = comp[(comp["scale"] == "1x") & (comp["config"] == "single")].iloc[0]
    makespan_1x = float(one_x_single["makespan_sec"])
    m_dot = f"{makespan_1x:.1f}"
    m_comma = m_dot.replace(".", ",")

    clo5_text = (era5_paths.docs_dir / "clo5_cloud_cost_tradeoff.md").read_text(encoding="utf-8")
    changelog_text = era5_paths.changelog_md.read_text(encoding="utf-8")
    assert (m_dot in clo5_text or m_comma in clo5_text or f"{round(makespan_1x)}" in clo5_text)
    assert "cloudsim" in changelog_text.lower()
