"""Tier 2 Boundary Value Analysis (BVA) and Negative E2E tests (40 tests: 5 per F1-F8)."""

from __future__ import annotations

import csv
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

import netCDF4
import numpy as np
import pandas as pd
import pyarrow.dataset as pa_ds
import pytest
import xarray as xr

from tests.e2e_era5.conftest import (
    E2E_END_LOCAL,
    E2E_END_UTC,
    E2E_GOLD_HOURS_PER_PROVINCE,
    E2E_GOLD_ORIGIN_END,
    E2E_GOLD_ORIGIN_START,
    E2E_GOLD_TARGET_END,
    E2E_HOURS_PER_PROVINCE,
    E2E_PROVINCE_COUNT,
    E2E_PROVINCE_NAMES,
    E2E_PROVINCE_SPECS,
    E2E_START_LOCAL,
    E2E_START_UTC,
    Era5Paths,
    alduchov_eskridge_rh,
    collect_era5_nc_inventory,
    normalize_era5_dataarray,
    open_nc_readonly_memory,
    read_parquet_table_pyarrow,
    scan_doc_for_drifted_features,
    scan_doc_for_stale_tokens,
    wind_uv_to_speed_dir,
)

pytestmark = pytest.mark.tier2


def _write_synthetic_nc(
    path: Path,
    *,
    time_name: str = "time",
    with_expver: bool = False,
    var_name: str = "t2m",
    fill_val: float = 300.0,
) -> Path:
    """Create a minimal valid NetCDF4 file in `path` via temporary ASCII build."""
    with tempfile.TemporaryDirectory() as ascii_tmp:
        build_nc = Path(ascii_tmp) / "mem.nc"
        ds = netCDF4.Dataset(str(build_nc), mode="w")
        try:
            ds.createDimension(time_name, 2)
            if with_expver:
                ds.createDimension("expver", 2)
            ds.createDimension("latitude", 2)
            ds.createDimension("longitude", 2)

            t_var = ds.createVariable(time_name, "i8", (time_name,))
            t_var.units = "hours since 2024-01-01 00:00:00"
            t_var[:] = np.array([0, 1], dtype=np.int64)

            lat_var = ds.createVariable("latitude", "f8", ("latitude",))
            lat_var[:] = np.array([21.25, 21.00], dtype=np.float64)  # descending on purpose

            lon_var = ds.createVariable("longitude", "f8", ("longitude",))
            lon_var[:] = np.array([105.75, 106.00], dtype=np.float64)

            if with_expver:
                e_var = ds.createVariable("expver", "i4", ("expver",))
                e_var[:] = np.array([1, 5], dtype=np.int32)
                v_var = ds.createVariable(var_name, "f4", (time_name, "expver", "latitude", "longitude"), fill_value=np.nan)
                arr = np.full((2, 2, 2, 2), np.nan, dtype=np.float32)
                arr[0, 0, :, :] = fill_val
                arr[1, 1, :, :] = fill_val + 1.0
                v_var[:] = arr
            else:
                v_var = ds.createVariable(var_name, "f4", (time_name, "latitude", "longitude"))
                v_var[:] = np.full((2, 2, 2), fill_val, dtype=np.float32)
        finally:
            ds.close()
        raw_bytes = build_nc.read_bytes()

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw_bytes)
    return path


# ==============================================================================
# F1 Boundaries & Negative Cases (5 Tests)
# ==============================================================================


def test_f1_leap_day_2024_present_and_2025_2026_absent(era5_paths: Era5Paths) -> None:
    """T2-F1-01: Verify 2024-02-29 has 264 rows (24*11), 2025/2026-02-29 have 0 rows, 1h step."""
    df = pd.read_csv(
        era5_paths.cleaned_tedp_province_csv,
        usecols=["province_name", "datetime"],
        parse_dates=["datetime"],
    )
    leap_2024 = df[df["datetime"].dt.strftime("%Y-%m-%d") == "2024-02-29"]
    assert len(leap_2024) == 24 * E2E_PROVINCE_COUNT, f"2024-02-29 row count {len(leap_2024)} != 264"
    assert len(df[df["datetime"].dt.strftime("%Y-%m-%d") == "2025-02-29"]) == 0
    assert len(df[df["datetime"].dt.strftime("%Y-%m-%d") == "2026-02-29"]) == 0

    for _, grp in df.groupby("province_name"):
        times = grp["datetime"].sort_values().reset_index(drop=True)
        diffs = times.diff().iloc[1:]
        assert (diffs == pd.Timedelta(hours=1)).all(), "Discontinuity detected across leap-day boundary"


def test_f1_exact_window_endpoints_no_out_of_range(era5_paths: Era5Paths) -> None:
    """T2-F1-02: Verify every province starts at 2024-01-01 00:00:00 and ends at 2026-06-30 23:00:00."""
    df = pd.read_csv(
        era5_paths.cleaned_tedp_province_csv,
        usecols=["province_name", "datetime"],
        parse_dates=["datetime"],
    )
    grouped = df.groupby("province_name")["datetime"]
    assert len(grouped) == E2E_PROVINCE_COUNT
    assert (grouped.min() == pd.Timestamp(E2E_START_LOCAL)).all()
    assert (grouped.max() == pd.Timestamp(E2E_END_LOCAL)).all()
    assert (grouped.count() == E2E_HOURS_PER_PROVINCE).all()


def test_f1_hcm_shared_province_id_disambiguation(era5_paths: Era5Paths) -> None:
    """T2-F1-03: Verify HCM station_id carries '_hcm' disambiguation suffix."""
    df = pd.read_csv(
        era5_paths.cleaned_tedp_province_csv,
        usecols=["province_name", "station_id", "station_code"],
        dtype=str,
    ).drop_duplicates()
    hcm = df[df["province_name"] == "HCM"]
    assert len(hcm) == 1
    assert hcm["station_id"].iloc[0] == "28429342215451431160939106697_hcm"
    assert hcm["station_code"].iloc[0] == "PROV_HCM"


def test_f1_no_duplicate_station_timestamp_pairs(era5_paths: Era5Paths) -> None:
    """T2-F1-04: Verify zero duplicate (station_code, datetime) and (province_name, datetime) pairs."""
    df = pd.read_csv(
        era5_paths.cleaned_tedp_province_csv,
        usecols=["province_name", "station_code", "datetime"],
    )
    assert df.duplicated(subset=["station_code", "datetime"]).sum() == 0
    assert df.duplicated(subset=["province_name", "datetime"]).sum() == 0


def test_f1_negative_sync_missing_input_raises(era5_paths: Era5Paths, tmp_path: Path) -> None:
    """T2-F1-05: Negative test — sync_tedp_province.load_data raises FileNotFoundError on missing CSV."""
    crawl_dir = str(era5_paths.code_dir / "crawl_data")
    if crawl_dir not in sys.path:
        sys.path.insert(0, crawl_dir)
    import sync_tedp_province

    with pytest.raises(FileNotFoundError):
        sync_tedp_province.load_data(tmp_path / "does_not_exist_tedp.csv")


# ==============================================================================
# F2 Boundaries & Negative Cases (5 Tests)
# ==============================================================================


def test_f2_utc_boundary_2023_12_31_1700_and_2026_06_30_1600(era5_paths: Era5Paths) -> None:
    """T2-F2-01: Verify Bronze NetCDF UTC time axis spans 2023-12-31 17:00 UTC .. 2026-06-30 16:00 UTC."""
    inv = collect_era5_nc_inventory(era5_paths.bronze_era5_dir)
    all_times = sorted(set().union(*inv["var_times"].values()))
    assert all_times, "No timestamps found in ERA5 NetCDF files"
    assert pd.Timestamp(all_times[0]) <= pd.Timestamp(E2E_START_UTC)
    assert pd.Timestamp(all_times[-1]) >= pd.Timestamp(E2E_END_UTC)


def test_f2_zip_magic_unpack_handling_oracle(era5_paths: Era5Paths, tmp_path: Path) -> None:
    """T2-F2-02: Verify ZIP PK\\x03\\x04 unpacking succeeds and ZIP without .nc raises RuntimeError."""
    crawl_dir = str(era5_paths.code_dir / "crawl_data")
    if crawl_dir not in sys.path:
        sys.path.insert(0, crawl_dir)
    import fill_era5_blh_cds

    inner_nc = _write_synthetic_nc(tmp_path / "inner_raw.nc", var_name="blh", fill_val=420.0)
    zip_as_nc = tmp_path / "cds_wrapped.nc"
    with zipfile.ZipFile(zip_as_nc, "w") as zf:
        zf.write(inner_nc, arcname="data_stream.nc")

    # Read-only memory helper must read ZIP-wrapped NetCDF seamlessly
    ds_mem = open_nc_readonly_memory(zip_as_nc)
    try:
        assert "blh" in ds_mem.data_vars
        assert float(ds_mem["blh"].values[0, 0, 0]) == pytest.approx(420.0, abs=1e-4)
    finally:
        ds_mem.close()

    # Production ensure_unpacked_netcdf must unpack ZIP in place on tmp_path
    fill_era5_blh_cds.ensure_unpacked_netcdf(zip_as_nc)
    assert zip_as_nc.read_bytes()[:4] != b"PK\x03\x04"

    # Negative case: ZIP with no .nc file must raise RuntimeError
    bad_zip = tmp_path / "no_nc.nc"
    with zipfile.ZipFile(bad_zip, "w") as zf:
        zf.writestr("README.txt", "no netcdf here")
    with pytest.raises(RuntimeError):
        open_nc_readonly_memory(bad_zip)
    with pytest.raises(RuntimeError):
        fill_era5_blh_cds.ensure_unpacked_netcdf(bad_zip)


def test_f2_unicode_vietnamese_path_netcdf_read(tmp_path: Path) -> None:
    """T2-F2-03: Verify RAM-byte NetCDF reading works under Vietnamese non-ASCII directory paths."""
    unicode_dir = tmp_path / "thử_nghiệm_năm_4_khí_tượng"
    nc_file = _write_synthetic_nc(unicode_dir / "era5_việt_nam.nc", var_name="t2m", fill_val=301.15)
    ds = open_nc_readonly_memory(nc_file)
    try:
        assert float(ds["t2m"].values[0, 0, 0]) == pytest.approx(301.15, abs=1e-4)
    finally:
        ds.close()


def test_f2_expver_or_valid_time_dimension_handling(tmp_path: Path) -> None:
    """T2-F2-04: Verify valid_time -> time renaming and expver bfill coalescing produce 0 NaNs."""
    nc_file = _write_synthetic_nc(
        tmp_path / "cds_beta_expver.nc",
        time_name="valid_time",
        with_expver=True,
        var_name="t2m",
        fill_val=298.5,
    )
    ds = open_nc_readonly_memory(nc_file)
    try:
        da = normalize_era5_dataarray(ds["t2m"])
        assert "time" in da.dims and "valid_time" not in da.dims
        assert "expver" not in da.dims
        assert not np.isnan(da.values).any()
        assert da.latitude.values[0] < da.latitude.values[-1]
    finally:
        ds.close()


def test_f2_leap_year_2024_02_29_in_netcdf(era5_paths: Era5Paths) -> None:
    """T2-F2-05: Verify 2024-02-29 00:00..23:00 UTC (24 steps) exist in Bronze NetCDF archives."""
    inv = collect_era5_nc_inventory(era5_paths.bronze_era5_dir)
    leap_hours = set(pd.date_range("2024-02-29 00:00:00", "2024-02-29 23:00:00", freq="h").to_pydatetime())
    for var_key, times in inv["var_times"].items():
        missing = leap_hours - times
        assert not missing, f"ERA5 var '{var_key}' missing 2024-02-29 UTC hours: {sorted(missing)[:5]}"


# ==============================================================================
# F3 Boundaries & Negative Cases (5 Tests)
# ==============================================================================


def test_f3_rh_clipping_and_extreme_bounds_oracle() -> None:
    """T2-F3-01: Verify Alduchov-Eskridge Magnus RH clips supersaturation (Td > T) to 100.0 & stays >= 0."""
    rh_super = alduchov_eskridge_rh(30.0, 30.05)
    assert rh_super == 100.0

    rh_saturated = alduchov_eskridge_rh(25.0, 25.0)
    assert rh_saturated == pytest.approx(100.0, abs=1e-9)

    rh_dry = alduchov_eskridge_rh(45.0, -10.0)
    assert 0.0 < rh_dry < 10.0


def test_f3_calm_and_cardinal_wind_direction_singularities() -> None:
    """T2-F3-02: Verify calm wind (0,0)->(0,0) and N/E/S/W cardinal meteorological FROM angles."""
    cases = [
        ((0.0, 0.0), (0.0, 0.0)),
        ((0.0, -5.0), (5.0, 0.0)),    # North wind blowing southward -> FROM 0 deg
        ((-5.0, 0.0), (5.0, 90.0)),   # East wind blowing westward -> FROM 90 deg
        ((0.0, 5.0), (5.0, 180.0)),   # South wind blowing northward -> FROM 180 deg
        ((5.0, 0.0), (5.0, 270.0)),   # West wind blowing eastward -> FROM 270 deg
    ]
    for (u10, v10), (exp_ws, exp_wd) in cases:
        ws, wd = wind_uv_to_speed_dir(u10, v10)
        assert ws == pytest.approx(exp_ws, abs=1e-9)
        assert wd == pytest.approx(exp_wd, abs=1e-9)


def test_f3_negative_era5_tp_clamped_to_zero(era5_paths: Era5Paths) -> None:
    """T2-F3-03: Verify negative floating-point tp noise clamps to 0.0 and CSV precipitation >= 0.0."""
    clamped = float(np.maximum(0.0, -1e-12 * 1000.0))
    assert clamped == 0.0

    df = pd.read_csv(era5_paths.weather_province_csv, usecols=["precipitation"])
    assert (df["precipitation"] >= 0.0).all(), "Negative precipitation found in weather CSV"
    assert (df["precipitation"] <= 300.0).all(), "Unrealistic hourly precipitation > 300 mm"


def test_f3_lam_dong_vs_gia_lai_barometric_pressure_sanity(era5_paths: Era5Paths) -> None:
    """T2-F3-04: Verify Lam Dong (1,484m) pressure in [820, 890] hPa vs coastal Gia Lai [970, 1035] hPa."""
    df = pd.read_csv(
        era5_paths.weather_province_csv,
        usecols=["province_name", "surface_pressure", "boundary_layer_height"],
    )
    ld = df[df["province_name"] == "Lâm Đồng"]["surface_pressure"]
    gl = df[df["province_name"] == "Gia Lai"]["surface_pressure"]
    assert ld.min() >= 820.0 and ld.max() <= 890.0, f"Lâm Đồng pressure out of [820,890]: [{ld.min()}, {ld.max()}]"
    assert gl.min() >= 970.0 and gl.max() <= 1035.0, f"Gia Lai pressure out of [970,1035]: [{gl.min()}, {gl.max()}]"
    assert (df["boundary_layer_height"] > 0.0).all(), "Non-positive BLH found"


def test_f3_bilinear_interpolation_within_4_corner_envelope(era5_paths: Era5Paths) -> None:
    """T2-F3-05: Verify CSV interpolated t2m for Hà Nội lies within 4-corner ERA5 NetCDF grid envelope."""
    hanoi = next(p for p in E2E_PROVINCE_SPECS if p["province_name"] == "Hà Nội")
    probe_local = pd.Timestamp("2024-06-15 12:00:00")
    probe_utc = probe_local - pd.Timedelta(hours=7)

    csv_df = pd.read_csv(
        era5_paths.weather_province_csv,
        usecols=["province_name", "datetime", "temperature_2m"],
        parse_dates=["datetime"],
    )
    csv_val = float(
        csv_df[(csv_df["province_name"] == "Hà Nội") & (csv_df["datetime"] == probe_local)]["temperature_2m"].iloc[0]
    )

    corner_vals = None
    for nc_path in sorted(era5_paths.bronze_era5_dir.glob("*.nc")):
        ds = open_nc_readonly_memory(nc_path)
        try:
            if "t2m" not in ds.data_vars and "2m_temperature" not in ds.data_vars:
                continue
            vname = "t2m" if "t2m" in ds.data_vars else "2m_temperature"
            da = normalize_era5_dataarray(ds[vname])
            times = pd.to_datetime(da["time"].values)
            if probe_utc not in set(times):
                continue
            t_idx = int(np.where(times == probe_utc)[0][0])
            da_t = da.isel(time=t_idx)
            lats = da_t["latitude"].values
            lons = da_t["longitude"].values
            lat_lo = float(lats[lats <= hanoi["latitude"]].max())
            lat_hi = float(lats[lats >= hanoi["latitude"]].min())
            lon_lo = float(lons[lons <= hanoi["longitude"]].max())
            lon_hi = float(lons[lons >= hanoi["longitude"]].min())
            sub = da_t.sel(latitude=[lat_lo, lat_hi], longitude=[lon_lo, lon_hi]).values.astype(np.float64) - 273.15
            corner_vals = sub[np.isfinite(sub)]
            break
        finally:
            ds.close()

    assert corner_vals is not None and len(corner_vals) > 0, "Probe timestamp 2024-06-15 05:00 UTC not found in t2m NetCDF"
    assert float(np.min(corner_vals)) - 1e-3 <= csv_val <= float(np.max(corner_vals)) + 1e-3


# ==============================================================================
# F4 Boundaries & Negative Cases (5 Tests)
# ==============================================================================


def test_f4_gold_48h_boundary_trim_exact_offsets(era5_paths: Era5Paths) -> None:
    """T2-F4-01: Verify exact 24h head/tail boundary trim between Silver TEDP and Gold features."""
    silver = read_parquet_table_pyarrow(era5_paths.silver_province_dir, columns=["province_name", "datetime"])
    gold = read_parquet_table_pyarrow(
        era5_paths.gold_features_dir, columns=["province_name", "origin_time", "target_time"]
    )

    for prov in E2E_PROVINCE_NAMES:
        s_dt = silver[silver["province_name"] == prov]["datetime"]
        g_prov = gold[gold["province_name"] == prov]
        assert g_prov["origin_time"].min() - s_dt.min() == pd.Timedelta(hours=24)
        assert s_dt.max() - g_prov["origin_time"].max() == pd.Timedelta(hours=24)
        assert g_prov["origin_time"].min() == pd.Timestamp(E2E_GOLD_ORIGIN_START)
        assert g_prov["origin_time"].max() == pd.Timestamp(E2E_GOLD_ORIGIN_END)
        assert g_prov["target_time"].max() == pd.Timestamp(E2E_GOLD_TARGET_END)


def test_f4_no_url_encoded_partition_collision_dirs(era5_paths: Era5Paths) -> None:
    """T2-F4-02: Verify 0 literal '%20' URL-encoded partition directories across Silver and Gold."""
    for pdir in (
        era5_paths.silver_station_dir,
        era5_paths.silver_province_dir,
        era5_paths.silver_weather_dir,
        era5_paths.gold_features_dir,
    ):
        assert pdir.is_dir(), f"Missing Parquet dir: {pdir}"
        part_dirs = [d for d in pdir.iterdir() if d.is_dir() and "=" in d.name]
        encoded = [d.name for d in part_dirs if "%" in d.name]
        assert not encoded, f"URL-encoded partition directories found in {pdir}: {encoded}"
        assert len(part_dirs) == E2E_PROVINCE_COUNT, f"Expected 11 partition dirs in {pdir}, found {len(part_dirs)}"


def test_f4_gold_math_invariants_cyclic_onehot_spatial(era5_paths: Era5Paths) -> None:
    """T2-F4-03: Verify unit-circle cyclic trig, exact 1-hot station sums, station_idx 0..10, norm [-1,1]."""
    onehot_cols = [f"station_id_{p['station_id']}" for p in E2E_PROVINCE_SPECS]
    cols = [
        "hour_sin", "hour_cos", "dow_sin", "dow_cos",
        "latitude_norm", "longitude_norm", "station_idx",
        *onehot_cols,
    ]
    gold = read_parquet_table_pyarrow(era5_paths.gold_features_dir, columns=cols)

    assert np.max(np.abs(gold["hour_sin"] ** 2 + gold["hour_cos"] ** 2 - 1.0)) < 1e-12
    assert np.max(np.abs(gold["dow_sin"] ** 2 + gold["dow_cos"] ** 2 - 1.0)) < 1e-12
    assert (gold[onehot_cols].sum(axis=1) == 1.0).all()
    assert set(gold["station_idx"].unique()) == set(range(E2E_PROVINCE_COUNT))
    assert (gold["latitude_norm"] >= -1.0 - 1e-12).all() and (gold["latitude_norm"] <= 1.0 + 1e-12).all()
    assert (gold["longitude_norm"] >= -1.0 - 1e-12).all() and (gold["longitude_norm"] <= 1.0 + 1e-12).all()


def test_f4_precip_sum_24h_and_thermodynamic_identities(era5_paths: Era5Paths) -> None:
    """T2-F4-04: Verify dew_point_deficit, ventilation_coef, and precip_sum_24h identities in Gold."""
    cols = [
        "temperature_2m", "dew_point_2m", "dew_point_deficit",
        "wind_speed_10m", "boundary_layer_height", "ventilation_coef",
        "precipitation", "precip_sum_24h",
    ]
    gold = read_parquet_table_pyarrow(era5_paths.gold_features_dir, columns=cols)
    assert np.max(np.abs(gold["dew_point_deficit"] - (gold["temperature_2m"] - gold["dew_point_2m"]))) < 1e-6
    assert np.max(np.abs(gold["ventilation_coef"] - (gold["wind_speed_10m"] * gold["boundary_layer_height"]))) < 1e-4
    assert (gold["precip_sum_24h"] >= 0.0).all()
    assert (gold["precip_sum_24h"] >= gold["precipitation"] - 1e-6).all()


def test_f4_negative_nonexistent_partition_filter_returns_zero_rows(era5_paths: Era5Paths) -> None:
    """T2-F4-05: Negative test — filtering nonexistent province returns 0 rows & pruning reads 1 fragment."""
    empty_df = read_parquet_table_pyarrow(era5_paths.gold_features_dir, province_name="Tỉnh Ảo Không Tồn Tại")
    assert len(empty_df) == 0

    dataset = pa_ds.dataset(era5_paths.gold_features_dir, format="parquet", partitioning="hive")
    frags = list(dataset.get_fragments(filter=(pa_ds.field("province_name") == "Hà Nội")))
    assert len(frags) >= 1
    for frag in frags:
        import urllib.parse
        assert "Hà Nội" in urllib.parse.unquote(frag.path)


# ==============================================================================
# F5 Boundaries & Negative Cases (5 Tests)
# ==============================================================================


@pytest.mark.slow_cli
def test_f5_du_bao_invalid_province_nonzero_exit(era5_paths: Era5Paths, tmp_path: Path) -> None:
    """T2-F5-01: Negative test — du_bao.py rejects unknown province with non-zero exit code."""
    proc = subprocess.run(
        [
            sys.executable,
            str(era5_paths.code_dir / "training" / "du_bao.py"),
            "--province",
            "Tỉnh Không Tồn Tại",
            "--output-dir",
            str(tmp_path),
            "--device",
            "cpu",
        ],
        cwd=str(era5_paths.root),
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert proc.returncode != 0
    combined_out = proc.stdout + "\n" + proc.stderr
    assert "Không tìm thấy tỉnh" in combined_out or "ValueError" in combined_out


@pytest.mark.slow_cli
def test_f5_du_bao_province_name_aliases_and_station_code(era5_paths: Era5Paths, tmp_path: Path) -> None:
    """T2-F5-02: Verify du_bao.py resolves 'Hà Nội', 'ha_noi', and 'PROV_HA_NOI' identically."""
    wea_df = pd.read_csv(era5_paths.weather_province_csv, dtype={"station_id": str, "station_code": str})
    wea_df["dt_parsed"] = pd.to_datetime(wea_df["datetime"])
    tail_24h = wea_df[
        (wea_df["dt_parsed"] >= "2026-06-30 00:00:00")
        & (wea_df["dt_parsed"] <= "2026-06-30 23:00:00")
    ].drop(columns=["dt_parsed"])
    assert len(tail_24h) == 24 * E2E_PROVINCE_COUNT

    fc_csv = tmp_path / "tail_24h.csv"
    tail_24h.to_csv(fc_csv, index=False, encoding="utf-8")

    dfs = []
    for idx, alias in enumerate(("Hà Nội", "ha_noi", "PROV_HA_NOI")):
        out_dir = tmp_path / f"alias_{idx}"
        proc = subprocess.run(
            [
                sys.executable,
                str(era5_paths.code_dir / "training" / "du_bao.py"),
                "--province",
                alias,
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
            timeout=90,
        )
        assert proc.returncode == 0, f"Alias '{alias}' failed:\n{proc.stdout}\n{proc.stderr}"
        dfs.append(pd.read_csv(out_dir / "ha_noi.csv", dtype={"station_id": str}))

    for df in dfs[1:]:
        assert (df["station_id"] == dfs[0]["station_id"]).all()
        assert np.max(np.abs(df["pm25_pred_ann"] - dfs[0]["pm25_pred_ann"])) < 1e-5


@pytest.mark.slow_cli
def test_f5_du_bao_missing_forecast_or_checkpoint_raises(era5_paths: Era5Paths, tmp_path: Path) -> None:
    """T2-F5-03: Negative test — du_bao.py fails cleanly on missing --forecast-csv or --checkpoint."""
    p1 = subprocess.run(
        [
            sys.executable,
            str(era5_paths.code_dir / "training" / "du_bao.py"),
            "--forecast-csv",
            str(tmp_path / "missing_fc.csv"),
            "--output-dir",
            str(tmp_path),
        ],
        cwd=str(era5_paths.root),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert p1.returncode != 0

    p2 = subprocess.run(
        [
            sys.executable,
            str(era5_paths.code_dir / "training" / "du_bao.py"),
            "--checkpoint",
            str(tmp_path / "missing_ckpt.pt"),
            "--output-dir",
            str(tmp_path),
        ],
        cwd=str(era5_paths.root),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert p2.returncode != 0


def test_f5_common_load_merged_missing_weather_parquet_fallback(
    era5_paths: Era5Paths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T2-F5-04: Verify common.load_merged falls back gracefully to CSV when SILVER_WEATHER_DIR is missing."""
    training_dir = str(era5_paths.code_dir / "training")
    if training_dir not in sys.path:
        sys.path.insert(0, training_dir)
    import common

    monkeypatch.setattr(common, "SILVER_WEATHER_DIR", tmp_path / "absent_weather_dir")
    df = common.load_merged(province_name="Hà Nội", use_parquet=True)
    assert len(df) == E2E_HOURS_PER_PROVINCE
    assert set(df["province_name"].unique()) == {"Hà Nội"}


def test_f5_ann_zero_future_leakage_in_split_boundaries(era5_paths: Era5Paths) -> None:
    """T2-F5-05: Verify train_end < val_end < test predictions target_time and origin < target by 24h."""
    metrics_data = json.loads(era5_paths.metrics_json.read_text(encoding="utf-8"))
    train_end = pd.Timestamp(metrics_data["train_end"])
    val_end = pd.Timestamp(metrics_data["val_end"])
    assert train_end < val_end

    preds = pd.read_csv(
        era5_paths.predictions_csv,
        usecols=["origin_time", "target_time"],
        parse_dates=["origin_time", "target_time"],
    )
    assert preds["target_time"].min() > val_end, "Test prediction overlaps validation/train window!"
    assert ((preds["target_time"] - preds["origin_time"]) == pd.Timedelta(hours=24)).all()


# ==============================================================================
# F6 Boundaries & Negative Cases (5 Tests)
# ==============================================================================


def test_f6_cloudsim_rejects_wrong_province_count_and_synthetic(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T2-F6-01: Negative test — CloudSim rejects 8-province profiles and non-'measured' provenance."""
    sim_dir = str(era5_paths.code_dir / "simulation")
    if sim_dir not in sys.path:
        sys.path.insert(0, sim_dir)
    import run_cloudsim_benchmark as rcb

    rows = list(csv.DictReader(era5_paths.workload_profile_csv.open(encoding="utf-8-sig")))
    maps = [r for r in rows if r["task_stage"] == "MAP_DATA_PREP"]
    ann = [r for r in rows if r["task_stage"] == "REDUCE_ANN_FULL_TRAIN"]

    bad_8 = tmp_path / "profile_8.csv"
    with bad_8.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(maps[:8] + ann)
    with pytest.raises(ValueError, match="nine"):
        rcb.read_profile(bad_8)

    bad_syn = tmp_path / "profile_syn.csv"
    syn_rows = [dict(r, measurement_source="synthetic") for r in rows]
    with bad_syn.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(syn_rows)
    with pytest.raises(ValueError, match="measured"):
        rcb.read_profile(bad_syn)


def test_f6_cloudsim_rejects_missing_hanoi_or_pandas_engine(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T2-F6-02: Negative test — measure_storage rejects profile without Hà Nội; CloudSim rejects engine='Pandas'."""
    sim_dir = str(era5_paths.code_dir / "simulation")
    if sim_dir not in sys.path:
        sys.path.insert(0, sim_dir)
    import measure_storage
    import run_cloudsim_benchmark as rcb

    rows = list(csv.DictReader(era5_paths.workload_profile_csv.open(encoding="utf-8-sig")))
    maps = [r for r in rows if r.get("task_stage") == "MAP_DATA_PREP"]
    non_member_prov = sorted(set(E2E_PROVINCE_NAMES) - {r["province_name"] for r in maps})[0]
    no_hanoi_rows = [
        dict(r, province_name=non_member_prov) if r.get("province_name") == "Hà Nội" else r
        for r in rows
    ]
    no_hanoi_csv = tmp_path / "profile_no_hanoi.csv"
    with no_hanoi_csv.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(no_hanoi_rows)
    with pytest.raises(ValueError, match="Hà Nội"):
        measure_storage.profile_provinces(no_hanoi_csv)

    s_rows = list(csv.DictReader(era5_paths.storage_benchmark_csv.open(encoding="utf-8-sig")))
    provs = {r["province_name"] for r in rows if r["task_stage"] == "MAP_DATA_PREP"}
    bad_eng_csv = tmp_path / "storage_pandas.csv"
    with bad_eng_csv.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(s_rows[0].keys()))
        w.writeheader()
        w.writerows([dict(r, engine="Pandas") for r in s_rows])
    with pytest.raises(ValueError, match="Spark"):
        rcb.read_storage(bad_eng_csv, provs)


def test_f6_cloudsim_rejects_outside_repo_output_path(era5_paths: Era5Paths) -> None:
    """T2-F6-03: Negative test — run_cloudsim_plus.container_path rejects paths outside repo root."""
    sim_dir = str(era5_paths.code_dir / "simulation")
    if sim_dir not in sys.path:
        sys.path.insert(0, sim_dir)
    import run_cloudsim_plus

    outside_path = Path(tempfile.gettempdir()) / "outside_cloudsim.csv"
    with pytest.raises(ValueError, match="inside the repository"):
        run_cloudsim_plus.container_path(outside_path)


def test_f6_cloudsim_minimum_60s_billing_and_negative_param_guard(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T2-F6-04: Verify invalid network/boot params raise ValueError & 60s minimum VM billing holds."""
    sim_dir = str(era5_paths.code_dir / "simulation")
    if sim_dir not in sys.path:
        sys.path.insert(0, sim_dir)
    import run_cloudsim_benchmark as rcb

    with pytest.raises(ValueError):
        rcb.run(era5_paths.workload_profile_csv, era5_paths.storage_benchmark_csv, tmp_path / "a.csv", 0.0, 30.0, 1.0)
    with pytest.raises(ValueError):
        rcb.run(era5_paths.workload_profile_csv, era5_paths.storage_benchmark_csv, tmp_path / "b.csv", 1000.0, -1.0, 1.0)

    comp = pd.read_csv(era5_paths.cost_comparison_csv)
    assert "min_60s_billing_binds" in comp.columns
    assert (comp["compute_usd_per_run"] > 0.0).all()

    # Exercise 60s minimum VM billing floor deterministically via a synthetic tiny 9-province profile (boot_seconds=0.0)
    import analyze_cloud_costs as acc

    provs9 = [p["province_name"] for p in E2E_PROVINCE_SPECS[:9]]
    sel_str = "|".join(provs9)
    tiny_prof = tmp_path / "tiny_profile.csv"
    with tiny_prof.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(
            f,
            fieldnames=[
                "task_id", "task_stage", "province_name", "input_rows", "output_rows",
                "output_size_mb", "total_cpu_time_sec", "measurement_source", "selected_provinces",
            ],
        )
        w.writeheader()
        for idx, p in enumerate(provs9):
            w.writerow(
                {
                    "task_id": f"map_{idx}",
                    "task_stage": "MAP_DATA_PREP",
                    "province_name": p,
                    "input_rows": 100,
                    "output_rows": 50,
                    "output_size_mb": 0.01,
                    "total_cpu_time_sec": 0.05,
                    "measurement_source": "measured",
                    "selected_provinces": sel_str,
                }
            )
        w.writerow(
            {
                "task_id": "ann",
                "task_stage": "REDUCE_ANN_FULL_TRAIN",
                "province_name": "ALL",
                "input_rows": 9 * 50,
                "output_rows": 9 * 50,
                "output_size_mb": 0.01,
                "total_cpu_time_sec": 0.1,
                "measurement_source": "measured",
                "selected_provinces": sel_str,
            }
        )

    tiny_stor = tmp_path / "tiny_storage.csv"
    with tiny_stor.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(
            f,
            fieldnames=[
                "scale", "engine", "format", "row_count", "storage_size_mb",
                "query_1prov_latency_ms", "bytes_scanned_mb", "measurement_source",
                "query_province", "selected_provinces",
            ],
        )
        w.writeheader()
        for scale, fac in (("1x", 1), ("10x", 10), ("50x", 50)):
            for fmt in ("CSV", "Parquet"):
                w.writerow(
                    {
                        "scale": scale,
                        "engine": "Spark",
                        "format": fmt,
                        "row_count": 900 * fac,
                        "storage_size_mb": 0.1 * fac,
                        "query_1prov_latency_ms": 1.0,
                        "bytes_scanned_mb": 0.01,
                        "measurement_source": "measured",
                        "query_province": "Hà Nội",
                        "selected_provinces": sel_str,
                    }
                )

    tiny_sim_rows = rcb.run(
        tiny_prof, tiny_stor, tmp_path / "tiny_analytic.csv",
        network_mbps=1000.0, boot_seconds=0.0, c2_core_factor=1.0,
    )
    tiny_sim_csv = tmp_path / "tiny_sim.csv"
    with tiny_sim_csv.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(tiny_sim_rows[0].keys()))
        w.writeheader()
        w.writerows([dict(r, simulation_engine="CloudSim Plus 8.5.7") for r in tiny_sim_rows])

    bronze_root = tmp_path / "tiny_bronze"
    (bronze_root / "tedp_raw_monthly").mkdir(parents=True)
    (bronze_root / "tedp_raw_monthly" / "m.csv").write_text("a\n1\n", encoding="utf-8")
    (bronze_root / "era5_cds_blh").mkdir(parents=True)
    (bronze_root / "era5_cds_blh" / "e.nc").write_bytes(b"0" * 1024)
    wea_root = tmp_path / "tiny_silver_wea"
    for p in provs9:
        part = wea_root / f"province_name={p}"
        part.mkdir(parents=True)
        (part / "part-0.parquet").write_bytes(b"1" * 512)

    tiny_cmp, _ = acc.analyze(
        tiny_stor, tiny_sim_csv, tiny_prof,
        tmp_path / "tiny_cmp.csv", tmp_path / "tiny_life.csv",
        bronze_root, wea_root,
    )
    short_rows = [r for r in tiny_cmp if r["min_60s_billing_binds"] is True]
    assert len(short_rows) >= 3, f"Expected sub-60s billing rows in tiny profile, got {tiny_cmp}"
    for r in short_rows:
        n_vms = int(r["vm_count"])
        sim_row = next(s for s in tiny_sim_rows if s["scale"] == r["scale"] and s["config"] == r["config"])
        floor_usd = n_vms * 60.0 * float(sim_row["price_usd_per_hour"]) / 3600.0
        assert float(sim_row["simulated_cost_usd"]) >= floor_usd - 1e-9
        assert float(r["compute_usd_per_run"]) >= floor_usd - 1e-9


def test_f6_analyze_cloud_costs_reads_bronze_era5_dir(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """T2-F6-05: Verify analyze_cloud_costs raises FileNotFoundError if era5_cds_blh missing & reflects real bytes."""
    sim_dir = str(era5_paths.code_dir / "simulation")
    if sim_dir not in sys.path:
        sys.path.insert(0, sim_dir)
    import analyze_cloud_costs

    fake_bronze = tmp_path / "bronze_missing_era5"
    (fake_bronze / "tedp_raw_monthly").mkdir(parents=True)
    with pytest.raises(FileNotFoundError):
        analyze_cloud_costs.analyze(
            era5_paths.storage_benchmark_csv,
            era5_paths.cloudsim_results_csv,
            era5_paths.workload_profile_csv,
            tmp_path / "cmp.csv",
            tmp_path / "life.csv",
            fake_bronze,
            era5_paths.silver_weather_dir,
        )

    _, life = analyze_cloud_costs.analyze(
        era5_paths.storage_benchmark_csv,
        era5_paths.cloudsim_results_csv,
        era5_paths.workload_profile_csv,
        tmp_path / "cmp_ok.csv",
        tmp_path / "life_ok.csv",
        era5_paths.bronze_dir,
        era5_paths.silver_weather_dir,
    )
    bronze_gb_expected = (
        analyze_cloud_costs.bytes_under(era5_paths.bronze_tedp_monthly_dir)
        + analyze_cloud_costs.bytes_under(era5_paths.bronze_era5_dir)
    ) / 1e9
    warm_1x = next(r for r in life if r["scale"] == "1x" and r["class_name"] == "Warm Nearline")
    assert float(warm_1x["size_gb"]) == pytest.approx(bronze_gb_expected, rel=1e-4)


# ==============================================================================
# F7 Boundaries & Negative Cases (5 Tests)
# ==============================================================================


@pytest.mark.slow_cli
def test_f7_conftest_rejects_stale_row_counts(era5_paths: Era5Paths, tmp_path: Path) -> None:
    """T2-F7-01: Verify tests/conftest.py assert_temporal_continuity accepts 21,888h and rejects stale 25,512h."""
    probe = tmp_path / "probe_conftest_bva.py"
    tests_dir_str = str(era5_paths.tests_dir)
    probe.write_text(
        f"""
import sys
import pandas as pd
import pytest
sys.path.insert(0, r"{tests_dir_str}")
import conftest as m4_conf

provinces = {E2E_PROVINCE_NAMES!r}
ok_times = pd.date_range("{E2E_START_LOCAL}", "{E2E_END_LOCAL}", freq="h")
assert len(ok_times) == {E2E_HOURS_PER_PROVINCE}
ok_df = pd.concat([pd.DataFrame({{"province_name": p, "datetime": ok_times}}) for p in provinces], ignore_index=True)
m4_conf.assert_temporal_continuity(ok_df)

stale_times = pd.date_range("{'2023'}-12-11 00:00:00", periods=25512, freq="h")
stale_df = pd.concat([pd.DataFrame({{"province_name": p, "datetime": stale_times}}) for p in provinces], ignore_index=True)
with pytest.raises(AssertionError):
    m4_conf.assert_temporal_continuity(stale_df)

gap_df = ok_df.drop(index=10).reset_index(drop=True)
with pytest.raises(AssertionError):
    m4_conf.assert_temporal_continuity(gap_df)
print("CONFTEST_BVA_OK")
""",
        encoding="utf-8",
    )
    proc = subprocess.run([sys.executable, str(probe)], capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0 and "CONFTEST_BVA_OK" in proc.stdout, (
        f"tests/conftest.py BVA failed:\n{proc.stdout}\n{proc.stderr}"
    )


@pytest.mark.slow_cli
def test_f7_pytest_collect_only_zero_errors_across_repo(era5_paths: Era5Paths) -> None:
    """T2-F7-02: Verify `pytest tests --ignore=tests/e2e_era5 --collect-only -q` exits 0 without stdout crash."""
    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "tests", "--ignore=tests/e2e_era5", "--collect-only", "-q"],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert proc.returncode == 0, f"Repo pytest collection crashed (rc={proc.returncode}):\n{proc.stdout}\n{proc.stderr}"


@pytest.mark.slow_cli
def test_f7_step1_docker_spark_and_adversarial_pass(era5_paths: Era5Paths) -> None:
    """T2-F7-03: Verify tests/test_step1_docker_spark.py and tests/test_step1_adversarial.py pass."""
    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "tests/test_step1_docker_spark.py",
            "tests/test_step1_adversarial.py",
            "-q",
        ],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=240,
    )
    assert proc.returncode == 0, f"Step 1 tests failed:\n{proc.stdout}\n{proc.stderr}"


@pytest.mark.slow_cli
def test_f7_no_silent_skips_masking_core_data_checks(era5_paths: Era5Paths) -> None:
    """T2-F7-04: Verify Steps 2-4 data parity suites record zero skipped tests."""
    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "tests/test_step2_bronze_silver.py",
            "tests/test_step3_silver_gold.py",
            "tests/test_step4_adversarial.py",
            "-rs",
            "-q",
        ],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert proc.returncode == 0, f"Steps 2-4 failed:\n{proc.stdout}\n{proc.stderr}"
    assert "skipped" not in proc.stdout.lower(), f"Silent skips detected in Steps 2-4:\n{proc.stdout}"


def test_f7_pytest_handles_missing_parquet_gracefully_in_fallback_test(era5_paths: Era5Paths) -> None:
    """T2-F7-05: Verify tests/test_step4_adversarial.py includes Parquet-missing fallback test & passes."""
    step4 = (era5_paths.tests_dir / "test_step4_adversarial.py").read_text(encoding="utf-8")
    assert "fallback" in step4.lower()
    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "tests/test_step4_adversarial.py", "-k", "fallback", "-q"],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, f"Fallback test failed:\n{proc.stdout}\n{proc.stderr}"


# ==============================================================================
# F8 Boundaries & Negative Cases (5 Tests)
# ==============================================================================


def test_f8_no_stale_2023_2026_11_window_in_main_docs(era5_paths: Era5Paths) -> None:
    """T2-F8-01: Negative audit — 0 stale pre-migration window/count tokens in README & active docs."""
    targets = [era5_paths.readme_md, *sorted(era5_paths.docs_dir.glob("*.md"))]
    hits: dict[str, list[str]] = {}
    for p in targets:
        if p.name == "era5_migration_changelog.md":
            continue
        found = scan_doc_for_stale_tokens(p.read_text(encoding="utf-8"))
        if found:
            hits[p.name] = found
    assert not hits, f"Stale window/row tokens remain in active docs: {hits}"


def test_f8_no_drifted_feature_names_in_pipeline_detail(era5_paths: Era5Paths) -> None:
    """T2-F8-02: Verify docs/pipeline_detail.md uses canonical 49 feature names and 0 drifted names."""
    text = (era5_paths.docs_dir / "pipeline_detail.md").read_text(encoding="utf-8")
    for canonical in ("pm25_lag0", "pm25_roll6", "dow_sin", "pblh_diff_24h", "precip_sum_24h"):
        assert canonical in text, f"Missing canonical feature '{canonical}' in docs/pipeline_detail.md"
    drifted = scan_doc_for_drifted_features(text)
    assert not drifted, f"Drifted feature names found in docs/pipeline_detail.md: {drifted}"


def test_f8_changelog_documents_all_8_required_areas(era5_paths: Era5Paths) -> None:
    """T2-F8-03: Verify docs/era5_migration_changelog.md covers Bronze TEDP, CDS ERA5, Silver/Gold, ANN, CloudSim, tests, docs."""
    text = era5_paths.changelog_md.read_text(encoding="utf-8").lower()
    required_topics = {
        "bronze_tedp": ("tedp_aqi_pm25_hourly", "cleaned_tedp_province_4y"),
        "cds_era5": ("reanalysis-era5-single-levels", "era5_cds_blh"),
        "lakehouse": ("tedp_province", "weather_province", "global_ann_features"),
        "training": ("train_global_ann", "du_bao"),
        "simulation": ("cloudsim", "cost_comparison"),
        "tests": ("tests/conftest.py", "pytest"),
        "docs": ("readme.md", "docs/"),
    }
    for area, keywords in required_topics.items():
        assert any(kw in text for kw in keywords), f"Changelog missing concrete details for area '{area}'"


def test_f8_docs_code_ui_not_fabricated(era5_paths: Era5Paths) -> None:
    """T2-F8-04: Verify code/ui/ remains empty and docs do not claim a new web UI was built."""
    ui_dir = era5_paths.code_dir / "ui"
    ui_files = [p for p in ui_dir.rglob("*") if p.is_file()] if ui_dir.exists() else []
    assert not ui_files, f"code/ui/ was expected to remain empty per user decision, found: {ui_files}"

    forbidden_ui_claims = re.compile(r"(đã\s+xây\s+dựng\s+(?:giao\s+diện\s+)?web\s+ui|built\s+new\s+streamlit\s+ui)", re.IGNORECASE)
    for p in (era5_paths.readme_md, era5_paths.changelog_md):
        if p.is_file():
            assert not forbidden_ui_claims.search(p.read_text(encoding="utf-8")), f"Fabricated UI claim in {p.name}"


def test_f8_docs_referenced_file_paths_exist(era5_paths: Era5Paths) -> None:
    """T2-F8-05: Verify relative code/docs/tests markdown links in era5_migration_changelog.md resolve on disk."""
    assert era5_paths.changelog_md.is_file(), f"Missing {era5_paths.changelog_md}"
    text = era5_paths.changelog_md.read_text(encoding="utf-8")
    link_paths = re.findall(r"\[[^\]]+\]\(((?:code|docs|tests|data_test|output)/[^)#\s]+)\)", text)
    backtick_paths = re.findall(r"`((?:code|docs|tests)/[A-Za-z0-9_./-]+\.(?:py|md))`", text)
    candidates = sorted(set(link_paths + backtick_paths))
    missing = [rel for rel in candidates if not (era5_paths.root / rel).exists()]
    assert not missing, f"Broken file references in docs/era5_migration_changelog.md: {missing}"
