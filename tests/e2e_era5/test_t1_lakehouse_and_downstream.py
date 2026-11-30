"""Tier 1 equivalence-class E2E tests for Features F4 (Spark Silver/Gold), F5 (Training/Forecast), F6 (CloudSim/Benchmarks)."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import torch

from tests.e2e_era5.conftest import (
    E2E_ANN_TEST_ROWS,
    E2E_ANN_TRAIN_ROWS,
    E2E_ANN_VAL_ROWS,
    E2E_CANONICAL_49_FEATURES,
    E2E_CORE9_COUNT,
    E2E_CORE9_GOLD_ROWS,
    E2E_CORE9_SILVER_ROWS,
    E2E_END_LOCAL,
    E2E_GOLD_ALL_COLS,
    E2E_GOLD_EXTRA_9_FEATURES,
    E2E_GOLD_HOURS_PER_PROVINCE,
    E2E_GOLD_ROWS,
    E2E_HOURS_PER_PROVINCE,
    E2E_PROVINCE_COUNT,
    E2E_PROVINCE_NAMES,
    E2E_SILVER_ROWS,
    E2E_START_LOCAL,
    E2E_VALID_DU_BAO_LEVELS,
    E2E_WEATHER_COLS,
    Era5Paths,
    compute_pandas_reference_gold,
    inspect_parquet_compression,
    list_parquet_partition_names,
    read_parquet_table_pyarrow,
)

pytestmark = pytest.mark.tier1


# ==============================================================================
# F4: Spark Lakehouse Silver & Gold Sync (5 Tests)
# ==============================================================================


def test_f4_silver_station_snappy_parquet_and_qcvn(era5_paths: Era5Paths) -> None:
    """T1-F4-01: Verify silver/tedp_station has 11 SNAPPY partitions, QCVN bounds, and 01/2024-06/2026 range."""
    st_dir = era5_paths.silver_station_dir
    assert st_dir.is_dir(), f"Missing Silver station Parquet dir: {st_dir}"

    parts, url_dirs = list_parquet_partition_names(st_dir)
    assert not url_dirs, f"Found literal URL-encoded partition dirs: {url_dirs}"
    assert sorted(parts) == sorted(E2E_PROVINCE_NAMES), f"Partition mismatch: {parts}"

    codecs = inspect_parquet_compression(st_dir)
    assert codecs == {"SNAPPY"}, f"Expected SNAPPY compression only, found {codecs}"

    df = read_parquet_table_pyarrow(st_dir, columns=["datetime", "pm25", "pm10", "aqi", "province_name"])
    assert len(df) > 0
    assert (df["pm25"].dropna() >= 0.0).all() and (df["pm25"].dropna() <= 500.0).all()
    assert (df["pm10"].dropna() >= 0.0).all() and (df["pm10"].dropna() <= 600.0).all()
    assert (df["aqi"].dropna() >= 0.0).all() and (df["aqi"].dropna() <= 500.0).all()
    assert df["datetime"].min() >= pd.Timestamp(E2E_START_LOCAL)
    assert df["datetime"].max() <= pd.Timestamp(E2E_END_LOCAL)


def test_f4_silver_province_and_weather_parity_240768(era5_paths: Era5Paths) -> None:
    """T1-F4-02: Verify silver/tedp_province & silver/weather_province match _4y CSVs on 240,768 rows (<1e-5)."""
    assert era5_paths.silver_province_dir.is_dir(), f"Missing {era5_paths.silver_province_dir}"
    assert era5_paths.silver_weather_dir.is_dir(), f"Missing {era5_paths.silver_weather_dir}"

    # Silver TEDP Province vs CSV
    s_tedp = read_parquet_table_pyarrow(era5_paths.silver_province_dir)
    c_tedp = pd.read_csv(
        era5_paths.cleaned_tedp_province_csv,
        dtype={"province_id": str, "station_id": str, "station_code": str},
        parse_dates=["datetime"],
    )
    assert len(s_tedp) == E2E_SILVER_ROWS, f"Silver tedp_province rows {len(s_tedp)} != {E2E_SILVER_ROWS}"
    assert len(c_tedp) == E2E_SILVER_ROWS, f"CSV tedp_province rows {len(c_tedp)} != {E2E_SILVER_ROWS}"

    s_tedp = s_tedp.sort_values(["province_name", "datetime"]).reset_index(drop=True)
    c_tedp = c_tedp.sort_values(["province_name", "datetime"]).reset_index(drop=True)
    for col in ("pm25", "pm10", "aqi", "pm25_gap_hours", "is_inserted"):
        diff = float(np.max(np.abs(s_tedp[col].to_numpy(dtype=np.float64) - c_tedp[col].to_numpy(dtype=np.float64))))
        assert diff < 1e-5, f"Silver vs CSV tedp_province mismatch on '{col}': max_diff={diff}"

    # Silver Weather Province vs CSV
    s_wea = read_parquet_table_pyarrow(era5_paths.silver_weather_dir)
    c_wea = pd.read_csv(
        era5_paths.weather_province_csv,
        dtype={"station_id": str, "station_code": str},
        parse_dates=["datetime"],
    )
    assert len(s_wea) == E2E_SILVER_ROWS, f"Silver weather_province rows {len(s_wea)} != {E2E_SILVER_ROWS}"
    assert set(s_wea["weather_source"].unique()) == {"era5_cds"}
    assert s_wea.isna().sum().sum() == 0

    s_wea = s_wea.sort_values(["province_name", "datetime"]).reset_index(drop=True)
    c_wea = c_wea.sort_values(["province_name", "datetime"]).reset_index(drop=True)
    for col in E2E_WEATHER_COLS:
        diff = float(np.max(np.abs(s_wea[col].to_numpy(dtype=np.float64) - c_wea[col].to_numpy(dtype=np.float64))))
        assert diff < 1e-5, f"Silver vs CSV weather_province mismatch on '{col}': max_diff={diff}"


def test_f4_gold_features_schema_240240_and_zero_nans(era5_paths: Era5Paths) -> None:
    """T1-F4-03: Verify gold/global_ann_features has 240,240 rows, 70 cols, SNAPPY, and exact pm25_lag48 head NaNs."""
    gold_dir = era5_paths.gold_features_dir
    assert gold_dir.is_dir(), f"Missing Gold features dir: {gold_dir}"

    parts, url_dirs = list_parquet_partition_names(gold_dir)
    assert not url_dirs, f"URL-encoded partition dirs found in Gold: {url_dirs}"
    assert sorted(parts) == sorted(E2E_PROVINCE_NAMES)
    assert inspect_parquet_compression(gold_dir) == {"SNAPPY"}

    gold_df = read_parquet_table_pyarrow(gold_dir)
    assert len(gold_df) == E2E_GOLD_ROWS, f"Expected {E2E_GOLD_ROWS} Gold rows, got {len(gold_df)}"
    assert set(gold_df.columns) == set(E2E_GOLD_ALL_COLS), (
        f"Gold column diff: extra={set(gold_df.columns) - set(E2E_GOLD_ALL_COLS)}, "
        f"missing={set(E2E_GOLD_ALL_COLS) - set(gold_df.columns)}"
    )
    gold_df = gold_df.sort_values(["province_name", "target_time"]).reset_index(drop=True)
    non_lag48_cols = [c for c in gold_df.columns if c != "pm25_lag48"]
    assert gold_df[non_lag48_cols].isna().sum().sum() == 0, "Non-lag48 Gold feature columns contain NaNs"
    lag48_nans = gold_df["pm25_lag48"].isna().to_numpy()
    row_in_prov = gold_df.groupby("province_name", sort=False).cumcount().to_numpy()
    assert int(lag48_nans.sum()) == 24 * E2E_PROVINCE_COUNT
    assert np.array_equal(lag48_nans, row_in_prov < 24), "pm25_lag48 NaNs must occur strictly in first 24h/province"

    per_prov = gold_df.groupby("province_name").size()
    assert (per_prov == E2E_GOLD_HOURS_PER_PROVINCE).all(), f"Per-province Gold count mismatch: {per_prov.to_dict()}"


def test_f4_gold_numerical_parity_vs_pandas_reference(era5_paths: Era5Paths) -> None:
    """T1-F4-04: Verify all 59 columns (49 canonical + 9 precomputed + y) match pure-Pandas reference within < 1e-5."""
    s_tedp = read_parquet_table_pyarrow(era5_paths.silver_province_dir)
    s_wea = read_parquet_table_pyarrow(era5_paths.silver_weather_dir)
    ref_gold = compute_pandas_reference_gold(s_tedp, s_wea)
    act_gold = read_parquet_table_pyarrow(era5_paths.gold_features_dir)

    assert len(act_gold) == len(ref_gold) == E2E_GOLD_ROWS, (
        f"Row mismatch: actual={len(act_gold)}, reference={len(ref_gold)}, expected={E2E_GOLD_ROWS}"
    )

    act_sorted = act_gold.sort_values(["province_name", "origin_time"]).reset_index(drop=True)
    ref_sorted = ref_gold.sort_values(["province_name", "origin_time"]).reset_index(drop=True)

    for col in ("y", *E2E_CANONICAL_49_FEATURES, *E2E_GOLD_EXTRA_9_FEATURES):
        act_vals = act_sorted[col].to_numpy(dtype=np.float64)
        ref_vals = ref_sorted[col].to_numpy(dtype=np.float64)
        act_nans = np.isnan(act_vals)
        ref_nans = np.isnan(ref_vals)
        assert np.array_equal(act_nans, ref_nans), f"NaN mask mismatch on '{col}'"
        valid = ~act_nans
        max_diff = float(np.max(np.abs(act_vals[valid] - ref_vals[valid]))) if np.any(valid) else 0.0
        assert max_diff < 1e-5, f"Gold vs Pandas parity failed on '{col}': max_diff={max_diff:.3e}"


def test_f4_pure_catalyst_ast_and_verification_report(era5_paths: Era5Paths) -> None:
    """T1-F4-05: Verify pure Catalyst AST compliance in spark_feature_engineering.py & verification report."""
    fe_path = era5_paths.code_dir / "lakehouse" / "spark_feature_engineering.py"
    tree = ast.parse(fe_path.read_text(encoding="utf-8"))

    forbidden_calls = {"udf", "pandas_udf", "applyInPandas", "toPandas"}
    found_forbidden: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = None
            if isinstance(node.func, ast.Name):
                name = node.func.id
            elif isinstance(node.func, ast.Attribute):
                name = node.func.attr
            if name in forbidden_calls:
                found_forbidden.append(name)
            for kw in node.keywords:
                if kw.arg == "inferSchema" and isinstance(kw.value, ast.Constant) and kw.value.value is True:
                    found_forbidden.append("inferSchema=True")
    assert not found_forbidden, f"Forbidden Spark anti-patterns found: {found_forbidden}"

    report = era5_paths.lakehouse_report_txt
    assert report.is_file(), f"Missing {report}"
    text = report.read_text(encoding="utf-8", errors="replace")
    assert "PASSED" in text.upper(), "Lakehouse verification report does not state PASSED"
    assert ("240,240" in text or "240240" in text), "Verification report missing 240,240 Gold count"


# ==============================================================================
# F5: Training & Forecast Serving Sync (5 Tests)
# ==============================================================================


def test_f5_common_load_merged_partition_pruning_21888(era5_paths: Era5Paths) -> None:
    """T1-F5-01: Verify common.load_merged('Hà Nội') returns 21,888 rows matching CSV within <1e-5."""
    training_dir = str(era5_paths.code_dir / "training")
    if training_dir not in sys.path:
        sys.path.insert(0, training_dir)
    import common  # safe: common.py uses sys.stdout.reconfigure, no TextIOWrapper replacement

    df_pq = common.load_merged(province_name="Hà Nội", use_parquet=True)
    df_csv = common.load_merged(province_name="Hà Nội", use_parquet=False)

    assert len(df_pq) == E2E_HOURS_PER_PROVINCE, f"Expected {E2E_HOURS_PER_PROVINCE} rows, got {len(df_pq)}"
    assert len(df_csv) == E2E_HOURS_PER_PROVINCE
    assert set(df_pq["province_name"].unique()) == {"Hà Nội"}
    assert df_pq[E2E_WEATHER_COLS + ["pm25", "pm10", "aqi"]].isna().sum().sum() == 0

    df_pq = df_pq.sort_values("datetime").reset_index(drop=True)
    df_csv = df_csv.sort_values("datetime").reset_index(drop=True)
    for col in ("pm25", *E2E_WEATHER_COLS):
        diff = float(np.max(np.abs(df_pq[col].to_numpy(dtype=np.float64) - df_csv[col].to_numpy(dtype=np.float64))))
        assert diff < 1e-5, f"common.load_merged Parquet vs CSV mismatch on '{col}': {diff}"


@pytest.mark.slow_cli
def test_f5_train_global_ann_import_safe_and_checkpoint_artifacts(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T1-F5-02: Verify train_global_ann import is pytest-capture safe (subprocess) & artifacts match 240,240."""
    probe_test = tmp_path / "test_import_ann_probe.py"
    training_dir = str(era5_paths.code_dir / "training").replace("\\", "/")
    probe_test.write_text(
        f"""
import sys
sys.path.insert(0, r"{training_dir}")

def test_import_and_print_still_works():
    orig_stdout = sys.stdout
    import train_global_ann
    assert sys.stdout is orig_stdout, "train_global_ann replaced sys.stdout at import time!"
    assert hasattr(train_global_ann, "load_features_dataset")
    print("pytest stdout capture intact")
""",
        encoding="utf-8",
    )
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", str(probe_test), "-q"],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert proc.returncode == 0, (
        f"Importing train_global_ann broke pytest capture! rc={proc.returncode}\n"
        f"stdout={proc.stdout}\nstderr={proc.stderr}"
    )

    # Verify trained checkpoint & output artifacts
    for p in (
        era5_paths.best_ann_model_pt,
        era5_paths.metrics_json,
        era5_paths.predictions_csv,
        era5_paths.epoch_history_csv,
    ):
        assert p.is_file(), f"Missing Global ANN artifact: {p}"

    ckpt = torch.load(era5_paths.best_ann_model_pt, map_location="cpu", weights_only=False)
    expected_ckpt_keys = {
        "model_state_dict",
        "best_config",
        "best_epoch",
        "best_val_rmse",
        "stop_reason",
        "continuous_cols",
        "all_feature_cols",
        "scaler_mean",
        "scaler_scale",
        "station_meta",
    }
    assert expected_ckpt_keys <= set(ckpt.keys()), f"Missing checkpoint keys: {expected_ckpt_keys - set(ckpt.keys())}"
    assert list(ckpt["all_feature_cols"]) == E2E_CANONICAL_49_FEATURES
    assert len(ckpt["station_meta"]) == E2E_PROVINCE_COUNT

    metrics_data = json.loads(era5_paths.metrics_json.read_text(encoding="utf-8"))
    assert metrics_data["n_total_samples"] == E2E_GOLD_ROWS
    assert metrics_data["n_provinces"] == E2E_PROVINCE_COUNT
    assert metrics_data["n_stations"] == E2E_PROVINCE_COUNT


def test_f5_global_ann_metrics_and_predictions_validity(era5_paths: Era5Paths) -> None:
    """T1-F5-03: Verify 70/10/20 split counts (168,168/24,024/48,048), valid metrics, and predictions.csv."""
    metrics_data = json.loads(era5_paths.metrics_json.read_text(encoding="utf-8"))
    assert metrics_data["n_train"] == E2E_ANN_TRAIN_ROWS
    assert metrics_data["n_val"] == E2E_ANN_VAL_ROWS
    assert metrics_data["n_test"] == E2E_ANN_TEST_ROWS

    gm = metrics_data["global_metrics"]["global_ann_test"]
    assert gm["rmse"] > 0 and np.isfinite(gm["rmse"])
    assert gm["mae"] > 0 and np.isfinite(gm["mae"])
    assert np.isfinite(gm["r2"])
    assert set(metrics_data["per_province_test_metrics"].keys()) == set(E2E_PROVINCE_NAMES)

    preds = pd.read_csv(era5_paths.predictions_csv)
    assert len(preds) == E2E_ANN_TEST_ROWS, f"Expected {E2E_ANN_TEST_ROWS} test predictions, got {len(preds)}"
    assert (preds["y_global_ann"] >= 0.0).all()
    assert preds["y_global_ann"].isna().sum() == 0


@pytest.mark.slow_cli
def test_f5_du_bao_backtest_tail_06_2026_cli(era5_paths: Era5Paths, tmp_path: Path) -> None:
    """T1-F5-04: Run du_bao.py non-destructively on 06/2026 ERA5 tail slice into tmp_path."""
    wea_df = pd.read_csv(era5_paths.weather_province_csv, dtype={"station_id": str, "station_code": str})
    wea_df["dt_parsed"] = pd.to_datetime(wea_df["datetime"])
    tail_24h = wea_df[
        (wea_df["dt_parsed"] >= "2026-06-30 00:00:00")
        & (wea_df["dt_parsed"] <= "2026-06-30 23:00:00")
    ].drop(columns=["dt_parsed"])
    assert len(tail_24h) == 24 * E2E_PROVINCE_COUNT, (
        f"06/2026 tail slice missing expected 264 rows (found {len(tail_24h)})"
    )

    fc_csv = tmp_path / "era5_tail_06_2026.csv"
    tail_24h.to_csv(fc_csv, index=False, encoding="utf-8")
    out_dir = tmp_path / "du_bao_out"

    proc = subprocess.run(
        [
            sys.executable,
            str(era5_paths.code_dir / "training" / "du_bao.py"),
            "--province",
            "Hà Nội",
            "--forecast-csv",
            str(fc_csv),
            "--output-dir",
            str(out_dir),
            "--device",
            "cpu",
        ],
        cwd=str(era5_paths.root),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, f"du_bao.py failed: rc={proc.returncode}\n{proc.stdout}\n{proc.stderr}"

    out_csv = out_dir / "ha_noi.csv"
    assert out_csv.is_file(), f"Missing du_bao output CSV: {out_csv}"
    out_df = pd.read_csv(out_csv)
    assert len(out_df) >= 24
    assert out_df.isna().sum().sum() == 0
    assert (out_df["pm25_pred_ann"] >= 0.0).all()
    assert set(out_df["air_quality_level"].unique()) <= E2E_VALID_DU_BAO_LEVELS


def test_f5_export_pm25_gnn_and_fetch_forecast_24h_contracts(era5_paths: Era5Paths) -> None:
    """T1-F5-05: Verify vietnam_4y.npy [21888, 11, 13] & fetch_forecast_24h.py Open-Meteo Forecast contract."""
    assert era5_paths.gnn_npy.is_file(), f"Missing GNN tensor: {era5_paths.gnn_npy}"
    assert era5_paths.gnn_cities_txt.is_file(), f"Missing GNN cities file: {era5_paths.gnn_cities_txt}"

    arr = np.load(era5_paths.gnn_npy)
    assert arr.shape == (E2E_HOURS_PER_PROVINCE, E2E_PROVINCE_COUNT, 13), f"Unexpected GNN shape: {arr.shape}"
    assert not np.isnan(arr).any(), "GNN tensor contains NaNs"

    city_lines = [ln.strip() for ln in era5_paths.gnn_cities_txt.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(city_lines) == E2E_PROVINCE_COUNT

    fetch_src = (era5_paths.code_dir / "crawl_data" / "fetch_forecast_24h.py").read_text(encoding="utf-8")
    assert "https://api.open-meteo.com/v1/forecast" in fetch_src
    assert "archive-api.open-meteo.com" not in fetch_src


# ==============================================================================
# F6: Simulation & Benchmark Sync (5 Tests)
# ==============================================================================


def test_f6_workload_profile_9_provinces_era5_counts(era5_paths: Era5Paths) -> None:
    """T1-F6-01: Verify workload_profile.csv covers 9 provinces (incl. Hà Nội) with 21,888->21,840 rows."""
    df = pd.read_csv(era5_paths.workload_profile_csv)
    maps = df[df["task_stage"] == "MAP_DATA_PREP"]
    ann = df[df["task_stage"] == "REDUCE_ANN_FULL_TRAIN"]

    assert len(maps) == E2E_CORE9_COUNT, f"Expected 9 MAP rows, got {len(maps)}"
    assert len(ann) == 1
    provs = set(maps["province_name"])
    assert len(provs) == E2E_CORE9_COUNT
    assert "Hà Nội" in provs
    assert provs < set(E2E_PROVINCE_NAMES)

    assert (maps["input_rows"] == E2E_HOURS_PER_PROVINCE).all()
    assert (maps["output_rows"] == E2E_GOLD_HOURS_PER_PROVINCE).all()
    assert int(ann["input_rows"].iloc[0]) == E2E_CORE9_GOLD_ROWS
    assert (df["measurement_source"] == "measured").all()


def test_f6_storage_benchmark_scales_and_compression(era5_paths: Era5Paths) -> None:
    """T1-F6-02: Verify storage_benchmark.csv 1x/10x/50x (196,992 * scale), Spark measured, Parquet < CSV."""
    df = pd.read_csv(era5_paths.storage_benchmark_csv)
    assert len(df) == 6
    assert (df["engine"].str.lower() == "spark").all()
    assert (df["measurement_source"] == "measured").all()
    assert set(df["query_province"].unique()) == {"Hà Nội"}

    for scale, factor in (("1x", 1), ("10x", 10), ("50x", 50)):
        sub = df[df["scale"] == scale]
        assert len(sub) == 2
        assert (sub["row_count"] == E2E_CORE9_SILVER_ROWS * factor).all()
        csv_mb = float(sub[sub["format"].str.lower() == "csv"]["storage_size_mb"].iloc[0])
        pq_mb = float(sub[sub["format"].str.lower() == "parquet"]["storage_size_mb"].iloc[0])
        assert pq_mb < csv_mb, f"Parquet ({pq_mb} MB) not smaller than CSV ({csv_mb} MB) at {scale}"


def test_f6_cloudsim_results_9_scenarios_and_billing(era5_paths: Era5Paths) -> None:
    """T1-F6-03: Verify cloudsim_results.csv has 9 scenarios, CloudSim Plus 8.5.7, asia-southeast1."""
    df = pd.read_csv(era5_paths.cloudsim_results_csv)
    assert len(df) == 9
    assert set(df["simulation_engine"].unique()) == {"CloudSim Plus 8.5.7"}
    assert set(df["region"].unique()) == {"asia-southeast1"}

    for scale in ("1x", "10x", "50x"):
        sub = df[df["scale"] == scale].set_index("config")
        assert sub.loc["max_parallel", "makespan_sec"] < sub.loc["balanced", "makespan_sec"]
        assert sub.loc["balanced", "makespan_sec"] < sub.loc["single", "makespan_sec"]
        assert sub.loc["single", "simulated_cost_usd"] > 0.0


def test_f6_clo5_cost_comparison_and_lifecycle(era5_paths: Era5Paths) -> None:
    """T1-F6-04: Verify cost_comparison.csv & storage_lifecycle.csv arithmetic & 14/1/13 lifecycle."""
    comp = pd.read_csv(era5_paths.cost_comparison_csv)
    life = pd.read_csv(era5_paths.storage_lifecycle_csv)

    assert len(comp) == 9
    assert len(life) == 9

    steady_sum = comp["compute_usd_per_run"] + comp["steady_storage_usd_per_month"]
    diff = np.abs(comp["steady_month_one_run_total_usd"] - steady_sum)
    assert (diff < 1e-6).all(), f"CLO5 steady total arithmetic mismatch: max_diff={diff.max()}"

    for scale in ("1x", "10x", "50x"):
        sub_l = life[life["scale"] == scale].set_index("class_name")
        assert int(sub_l.loc["Hot Standard", "months"]) == 14
        assert int(sub_l.loc["Warm Nearline", "months"]) == 1
        assert int(sub_l.loc["Cold Archive", "months"]) == 13
        assert float(sub_l.loc["Warm Nearline", "size_gb"]) > 0.0


def test_f6_spark_storage_benchmark_full_11_provinces(era5_paths: Era5Paths) -> None:
    """T1-F6-05: Verify spark_storage_benchmark.csv covers all 11 provinces (240,768 * factor)."""
    df = pd.read_csv(era5_paths.spark_storage_benchmark_csv)
    assert len(df) == 6
    for scale, factor in (("1x", 1), ("10x", 10), ("50x", 50)):
        sub = df[df["scale"] == scale]
        assert len(sub) == 2
        assert (sub["row_count"] == E2E_SILVER_ROWS * factor).all()
        pq_row = sub[sub["format"].str.contains("Parquet", case=False)].iloc[0]
        assert pq_row["compression_ratio_pct"] > 50.0
        assert pq_row["pruning_speedup_factor"] > 1.0
