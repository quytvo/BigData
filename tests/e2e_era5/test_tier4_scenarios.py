"""Tier 4 Realistic End-to-End Application Scenarios (5 Scenarios: T4-S1 .. T4-S5)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from tests.e2e_era5.conftest import (
    E2E_CANONICAL_49_FEATURES,
    E2E_CORE9_GOLD_ROWS,
    E2E_CORE9_SILVER_ROWS,
    E2E_PROVINCE_COUNT,
    E2E_PROVINCE_SPECS,
    E2E_SILVER_ROWS,
    E2E_VALID_DU_BAO_LEVELS,
    E2E_WEATHER_COLS,
    Era5Paths,
    alduchov_eskridge_rh,
    assert_not_f7_subprocess,
    extract_era5_weather_at_points,
    read_parquet_table_pyarrow,
    scan_doc_for_drifted_features,
    scan_doc_for_openmeteo_historical_contradictions,
    scan_doc_for_stale_tokens,
    wind_speed_dir_to_uv,
)

pytestmark = pytest.mark.tier4


@pytest.mark.slow_cli
def test_t4_s1_multi_province_backtest_forecast_06_2026_tail(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T4-S1: Multi-province 24h backtest forecast on 06/2026 ERA5 tail window (Hà Nội, HCM, Đà Nẵng + invalid)."""
    wea_df = pd.read_csv(era5_paths.weather_province_csv, dtype={"station_id": str, "station_code": str})
    wea_df["dt_parsed"] = pd.to_datetime(wea_df["datetime"])
    tail_24h = wea_df[
        (wea_df["dt_parsed"] >= "2026-06-30 00:00:00")
        & (wea_df["dt_parsed"] <= "2026-06-30 23:00:00")
    ].drop(columns=["dt_parsed"])
    assert len(tail_24h) == 24 * E2E_PROVINCE_COUNT, f"Expected 264 tail rows, got {len(tail_24h)}"

    fc_csv = tmp_path / "era5_tail_2026_06_30.csv"
    tail_24h.to_csv(fc_csv, index=False, encoding="utf-8")
    out_dir = tmp_path / "du_bao_multi"

    for prov, slug in (("Hà Nội", "ha_noi"), ("HCM", "hcm"), ("Đà Nẵng", "da_nang")):
        proc = subprocess.run(
            [
                sys.executable,
                str(era5_paths.code_dir / "training" / "du_bao.py"),
                "--province",
                prov,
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
        assert proc.returncode == 0, f"du_bao failed for {prov}: {proc.stdout}\n{proc.stderr}"
        out_csv = out_dir / f"{slug}.csv"
        assert out_csv.is_file(), f"Missing output CSV: {out_csv}"
        df = pd.read_csv(out_csv)
        assert len(df) >= 24
        assert df.isna().sum().sum() == 0
        assert (df["pm25_pred_ann"] >= 0.0).all()
        assert set(df["air_quality_level"].unique()) <= E2E_VALID_DU_BAO_LEVELS
        assert np.max(np.abs(df["dew_point_deficit"] - (df["temperature_2m"] - df["dew_point_2m"]))) <= 0.02
        vent_tol = 0.006 * df["boundary_layer_height"] + 0.006 * df["wind_speed_10m"] + 0.02
        assert (np.abs(df["ventilation_coef"] - (df["wind_speed_10m"] * df["boundary_layer_height"])) <= vent_tol).all()
        assert (df["precip_sum_24h"] >= 0.0).all()

    bad = subprocess.run(
        [
            sys.executable,
            str(era5_paths.code_dir / "training" / "du_bao.py"),
            "--province",
            "Tỉnh Giả Lập",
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
        timeout=60,
    )
    assert bad.returncode != 0


def test_t4_s2_vietnam_seasonal_regional_diurnal_meteorology_audit(
    era5_paths: Era5Paths,
) -> None:
    """T4-S2: Full 240,768-row Silver Weather meteorological physics audit across Vietnam's climates."""
    df = read_parquet_table_pyarrow(
        era5_paths.silver_weather_dir,
        columns=[
            "province_name",
            "datetime",
            "temperature_2m",
            "relative_humidity_2m",
            "dew_point_2m",
            "surface_pressure",
            "precipitation",
            "wind_speed_10m",
            "wind_direction_10m",
            "boundary_layer_height",
            "weather_source",
        ],
    )
    assert len(df) == E2E_SILVER_ROWS
    assert set(df["weather_source"].unique()) == {"era5_cds"}

    # 1. Highland (Lâm Đồng 1484m) vs 10 lowland/coastal provinces barometric contrast
    ld_p = df[df["province_name"] == "Lâm Đồng"]["surface_pressure"]
    low_p = df[df["province_name"] != "Lâm Đồng"]["surface_pressure"]
    assert 820.0 <= ld_p.min() and ld_p.max() <= 890.0
    assert 940.0 <= low_p.min() and low_p.max() <= 1045.0
    assert ld_p.mean() < low_p.min() - 80.0

    # 2. North winter (DJF) vs summer (JJA) & North vs South winter contrast
    df["month"] = df["datetime"].dt.month
    df["hour"] = df["datetime"].dt.hour
    hn = df[df["province_name"] == "Hà Nội"]
    hcm = df[df["province_name"] == "HCM"]

    hn_jja = float(hn[hn["month"].isin([6, 7, 8])]["temperature_2m"].mean())
    hn_djf = float(hn[hn["month"].isin([12, 1, 2])]["temperature_2m"].mean())
    hcm_djf = float(hcm[hcm["month"].isin([12, 1, 2])]["temperature_2m"].mean())
    assert hn_jja - hn_djf >= 6.0, f"Hà Nội seasonal range too small: JJA={hn_jja}, DJF={hn_djf}"
    assert hcm_djf - hn_djf >= 4.0, f"Winter North-South gradient too small: HCM={hcm_djf}, HN={hn_djf}"

    # 3. South Vietnam wet (MJJASO) vs dry (DJFMA) monsoon precipitation
    hcm_wet = float(hcm[hcm["month"].isin([5, 6, 7, 8, 9, 10])]["precipitation"].mean())
    hcm_dry = float(hcm[hcm["month"].isin([12, 1, 2, 3, 4])]["precipitation"].mean())
    assert hcm_wet > 3.0 * hcm_dry, f"HCM monsoon contrast too weak: wet={hcm_wet}, dry={hcm_dry}"

    # 4. Diurnal Planetary Boundary Layer Cycle across all provinces
    day_blh = float(df[df["hour"].between(10, 16)]["boundary_layer_height"].mean())
    night_blh = float(df[df["hour"].between(0, 5)]["boundary_layer_height"].mean())
    assert day_blh > 2.0 * night_blh, f"Diurnal BLH cycle too weak: day={day_blh}, night={night_blh}"

    # 5. Global Magnus RH & inverse wind vector consistency
    rh_oracle = alduchov_eskridge_rh(df["temperature_2m"].to_numpy(), df["dew_point_2m"].to_numpy())
    assert float(np.mean(np.abs(df["relative_humidity_2m"].to_numpy() - rh_oracle))) < 0.05
    u_rec, v_rec = wind_speed_dir_to_uv(df["wind_speed_10m"].to_numpy(), df["wind_direction_10m"].to_numpy())
    ws_rec = np.hypot(u_rec, v_rec)
    assert float(np.max(np.abs(ws_rec - df["wind_speed_10m"].to_numpy()))) < 1e-6


@pytest.mark.slow_cli
def test_t4_s3_end_to_end_bronze_nc_to_silver_gold_ann_parity(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T4-S3: Trace Hà Nội probe 2026-06-15 12:00 end-to-end from Bronze NetCDF -> Silver -> Gold -> ANN."""
    probe_target = pd.Timestamp("2026-06-15 12:00:00")
    probe_origin = probe_target - pd.Timedelta(hours=24)
    hanoi_spec = next(p for p in E2E_PROVINCE_SPECS if p["province_name"] == "Hà Nội")

    # 1. Bronze NetCDF extraction at probe_target
    nc_df = extract_era5_weather_at_points(
        era5_paths.bronze_era5_dir, [hanoi_spec], target_local_times=[probe_target]
    )
    assert len(nc_df) == 1

    # 2. Silver weather parity
    sil_wea = read_parquet_table_pyarrow(era5_paths.silver_weather_dir, province_name="Hà Nội")
    sil_row = sil_wea[sil_wea["datetime"] == probe_target]
    assert len(sil_row) == 1
    for col in ("temperature_2m", "dew_point_2m", "surface_pressure", "precipitation", "wind_speed_10m", "boundary_layer_height"):
        assert abs(float(nc_df[col].iloc[0]) - float(sil_row[col].iloc[0])) < 1e-2

    # 3. Silver TEDP + Gold 49-feature parity
    sil_tedp = read_parquet_table_pyarrow(era5_paths.silver_province_dir, province_name="Hà Nội")
    sil_pm25_t = float(sil_tedp[sil_tedp["datetime"] == probe_target]["pm25"].iloc[0])

    gold_hn = read_parquet_table_pyarrow(era5_paths.gold_features_dir, province_name="Hà Nội")
    gold_row = gold_hn[gold_hn["origin_time"] == probe_origin]
    assert len(gold_row) == 1
    assert gold_row["target_time"].iloc[0] == probe_target
    assert abs(float(gold_row["y"].iloc[0]) - sil_pm25_t) < 1e-5
    for col in E2E_WEATHER_COLS:
        assert abs(float(gold_row[col].iloc[0]) - float(sil_row[col].iloc[0])) < 1e-5

    # 4. Isolated ANN forward pass on the full 11-province Gold snapshot at probe_origin
    gold_all_t = read_parquet_table_pyarrow(era5_paths.gold_features_dir)
    snap = gold_all_t[gold_all_t["origin_time"] == probe_origin].sort_values("station_idx")
    assert len(snap) == E2E_PROVINCE_COUNT
    snap_path = tmp_path / "gold_snap.parquet"
    snap.to_parquet(snap_path, index=False)

    training_dir = str(era5_paths.code_dir / "training")
    probe_py = tmp_path / "run_ann_probe.py"
    probe_py.write_text(
        f"""
import sys, torch, pandas as pd, numpy as np
sys.path.insert(0, r"{training_dir}")
import train_global_ann as tga

ckpt = torch.load(r"{str(era5_paths.best_ann_model_pt)}", map_location="cpu", weights_only=False)
snap = pd.read_parquet(r"{str(snap_path)}")
cont = ckpt["continuous_cols"]
all_cols = ckpt["all_feature_cols"]
df_s = snap[all_cols].copy()
mean = np.asarray(ckpt["scaler_mean"], dtype=np.float32)
scale = np.asarray(ckpt["scaler_scale"], dtype=np.float32)
safe_scale = np.where(scale == 0, 1.0, scale)
df_s[cont] = (df_s[cont].to_numpy(dtype=np.float32) - mean) / safe_scale
x = torch.from_numpy(df_s.to_numpy(dtype=np.float32)).unsqueeze(0)
lag0 = torch.from_numpy(snap["pm25_lag0"].to_numpy(dtype=np.float32)).unsqueeze(0)

cfg = ckpt["best_config"]
station_meta_df = pd.DataFrame(ckpt["station_meta"]).sort_values("station_idx").reset_index(drop=True)
prior = tga.build_spatial_prior_matrix(station_meta_df)
model = tga.SpatioTemporalGlobalANN(
    num_features=len(all_cols),
    num_stations=len(station_meta_df),
    spatial_prior=prior,
    hidden_dim=int(cfg["hidden_dim"]),
    n_layers=int(cfg["n_layers"]),
    station_emb_dim=int(cfg["station_emb_dim"]),
    activation=str(cfg["activation"]),
    dropout=float(cfg["dropout"]),
    norm_type=str(cfg["norm_type"]),
    max_spatial_gate=float(cfg.get("max_spatial_gate", 0.3)),
    attention_temp=float(cfg.get("attention_temp", 1.0)),
)
model.load_state_dict(ckpt["model_state_dict"])
model.eval()
with torch.no_grad():
    out, _ = model(x, lag0)
pred_hn = float(out[0, {hanoi_spec['station_idx']}].item())
assert np.isfinite(pred_hn) and pred_hn >= 0.0
print(f"ANN_PROBE_PRED={{pred_hn:.4f}}")
""",
        encoding="utf-8",
    )
    proc = subprocess.run([sys.executable, str(probe_py)], capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0 and "ANN_PROBE_PRED=" in proc.stdout, (
        f"ANN forward pass failed:\n{proc.stdout}\n{proc.stderr}"
    )


def test_t4_s4_cloudsim_9_province_scaling_and_clo5_reproduction(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T4-S4: End-to-end 9-province CloudSim scaling (1x/10x/50x) & deterministic CLO5 reproduction."""
    wp = pd.read_csv(era5_paths.workload_profile_csv)
    sb = pd.read_csv(era5_paths.storage_benchmark_csv)
    cs = pd.read_csv(era5_paths.cloudsim_results_csv)
    comp = pd.read_csv(era5_paths.cost_comparison_csv)

    maps = wp[wp["task_stage"] == "MAP_DATA_PREP"]
    assert len(maps) == 9 and "Hà Nội" in set(maps["province_name"])
    assert (maps["input_rows"] == 21888).all() and (maps["output_rows"] == 21840).all()
    assert int(wp[wp["task_stage"] == "REDUCE_ANN_FULL_TRAIN"]["input_rows"].iloc[0]) == E2E_CORE9_GOLD_ROWS

    for scale, factor in (("1x", 1), ("10x", 10), ("50x", 50)):
        sb_s = sb[sb["scale"] == scale]
        assert (sb_s["row_count"] == E2E_CORE9_SILVER_ROWS * factor).all()
        csv_mb = float(sb_s[sb_s["format"].str.lower() == "csv"]["storage_size_mb"].iloc[0])
        pq_mb = float(sb_s[sb_s["format"].str.lower() == "parquet"]["storage_size_mb"].iloc[0])
        assert (csv_mb - pq_mb) / csv_mb > 0.50

        cs_s = cs[cs["scale"] == scale].set_index("config")
        assert cs_s.loc["single", "speedup"] < cs_s.loc["balanced", "speedup"] < cs_s.loc["max_parallel", "speedup"]

        comp_s = comp[comp["scale"] == scale].set_index("config")
        assert comp_s.loc["single", "compute_usd_per_run"] < comp_s.loc["max_parallel", "compute_usd_per_run"]
        assert (
            comp_s.loc["balanced", "marginal_compute_usd_per_minute_saved"]
            < comp_s.loc["max_parallel", "marginal_compute_usd_per_minute_saved"]
        )

    # Re-run analyze_cloud_costs.analyze into tmp_path and assert reproduction
    sim_dir = str(era5_paths.code_dir / "simulation")
    if sim_dir not in sys.path:
        sys.path.insert(0, sim_dir)
    import analyze_cloud_costs as acc

    repro_cmp = tmp_path / "repro_cost_comparison.csv"
    repro_life = tmp_path / "repro_storage_lifecycle.csv"
    acc.analyze(
        era5_paths.storage_benchmark_csv,
        era5_paths.cloudsim_results_csv,
        era5_paths.workload_profile_csv,
        repro_cmp,
        repro_life,
        era5_paths.bronze_dir,
        era5_paths.silver_weather_dir,
    )
    repro_df = pd.read_csv(repro_cmp)
    for col in ("compute_usd_per_run", "steady_storage_usd_per_month", "steady_month_one_run_total_usd"):
        assert np.max(np.abs(repro_df[col] - comp[col])) < 1e-6


@pytest.mark.slow_cli
def test_t4_s5_full_governance_audit_tests_changelog_and_docs(era5_paths: Era5Paths) -> None:
    """T4-S5: Full governance audit — synchronized tests/ exits 0 + changelog & docs 100% consistent."""
    assert_not_f7_subprocess()
    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "tests", "--ignore=tests/e2e_era5", "-q"],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert proc.returncode == 0, f"Synchronized tests/ suite failed:\n{proc.stdout}\n{proc.stderr}"

    assert era5_paths.changelog_md.is_file()
    for path in (era5_paths.readme_md, *sorted(era5_paths.docs_dir.glob("*.md"))):
        text = path.read_text(encoding="utf-8")
        if path.name != "era5_migration_changelog.md":
            assert not scan_doc_for_stale_tokens(text), f"Stale tokens in {path.name}"
            assert not scan_doc_for_openmeteo_historical_contradictions(text), f"Contradiction in {path.name}"
        if path.name == "pipeline_detail.md":
            assert not scan_doc_for_drifted_features(text), "Drifted features in pipeline_detail.md"
