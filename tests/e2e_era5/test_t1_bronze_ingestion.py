"""Tier 1 equivalence-class E2E tests for Features F1 (Bronze TEDP), F2 (CDS ERA5), F3 (ERA5 Derivation)."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from tests.e2e_era5.conftest import (
    E2E_BRONZE_RAW_COLS,
    E2E_END_LOCAL,
    E2E_END_UTC,
    E2E_ERA5_VAR_ALIASES,
    E2E_HOURS_PER_PROVINCE,
    E2E_PROVINCE_COUNT,
    E2E_PROVINCE_NAMES,
    E2E_PROVINCE_SPECS,
    E2E_SILVER_ROWS,
    E2E_SILVER_TEDP_COLS,
    E2E_SILVER_WEATHER_COLS,
    E2E_START_LOCAL,
    E2E_START_UTC,
    E2E_VALID_AQI_LABELS,
    E2E_VALID_TIME_SLOTS,
    E2E_WEATHER_COLS,
    Era5Paths,
    alduchov_eskridge_rh,
    collect_era5_nc_inventory,
    extract_era5_weather_at_points,
    open_nc_readonly_memory,
    resolve_nc_var_name,
    wind_speed_dir_to_uv,
)

pytestmark = pytest.mark.tier1


# ==============================================================================
# F1: Bronze TEDP Reconstruction (5 Tests)
# ==============================================================================


def test_f1_bronze_hourly_rebuilt_from_monthly_window(era5_paths: Era5Paths) -> None:
    """T1-F1-01: Verify bronze/tedp_aqi_pm25_hourly.csv exists and aligns with 01/2024-06/2026 monthly CSVs."""
    hourly_csv = era5_paths.bronze_tedp_hourly_csv
    assert hourly_csv.is_file(), f"Missing rebuilt Bronze hourly TEDP CSV: {hourly_csv}"
    assert hourly_csv.stat().st_size > 1_000_000, f"Bronze hourly CSV unexpectedly small: {hourly_csv.stat().st_size} bytes"

    monthly_files = sorted(era5_paths.bronze_tedp_monthly_dir.glob("tedp_202[456]-*.csv"))
    assert len(monthly_files) >= 30, f"Expected >= 30 monthly TEDP files in 01/2024-06/2026, found {len(monthly_files)}"

    df = pd.read_csv(
        hourly_csv,
        usecols=["province_name", "station_code", "datetime", "pm25", "aqi", "pm10"],
        dtype={"province_name": str, "station_code": str},
        low_memory=False,
    )
    header_cols = list(pd.read_csv(hourly_csv, nrows=0).columns)
    assert header_cols == E2E_BRONZE_RAW_COLS, f"Unexpected Bronze columns: {header_cols}"

    dt = pd.to_datetime(df["datetime"])
    assert dt.min() <= pd.Timestamp("2024-01-01 01:00:00"), f"Bronze start too late: {dt.min()}"
    assert dt.max() >= pd.Timestamp("2026-06-30 22:00:00"), f"Bronze end too early: {dt.max()}"
    assert dt.max() <= pd.Timestamp(E2E_END_LOCAL), f"Bronze contains un-trimmed post-06/2026 rows: {dt.max()}"
    assert dt.min() >= pd.Timestamp(E2E_START_LOCAL), f"Bronze contains pre-01/2024 rows: {dt.min()}"

    # Spot-check Jan 2024 monthly CSV counts against rebuilt hourly file
    jan_2024 = pd.read_csv(era5_paths.bronze_tedp_monthly_dir / "tedp_2024-01.csv", usecols=["station_code", "datetime"])
    jan_hourly = df[(dt >= "2024-01-01 00:00:00") & (dt <= "2024-01-31 23:00:00")]
    assert len(jan_hourly) >= len(jan_2024.drop_duplicates(["station_code", "datetime"])) * 0.95


def test_f1_cleaned_tedp_province_schema_and_cardinality(era5_paths: Era5Paths) -> None:
    """T1-F1-02: Verify data_test/cleaned_tedp_province_4y.csv has exact 240,768 rows x 30 cols."""
    csv_path = era5_paths.cleaned_tedp_province_csv
    assert csv_path.is_file(), f"Missing {csv_path}"

    df = pd.read_csv(csv_path, dtype={"province_id": str, "station_id": str, "station_code": str}, low_memory=False)
    assert list(df.columns) == E2E_SILVER_TEDP_COLS, f"Column mismatch: {list(df.columns)}"
    assert len(df) == E2E_SILVER_ROWS, f"Expected {E2E_SILVER_ROWS} rows, got {len(df)}"

    provinces = sorted(df["province_name"].unique().tolist())
    assert provinces == sorted(E2E_PROVINCE_NAMES), f"Province mismatch: {provinces}"

    for col in ("pm25", "pm10", "aqi", "datetime", "province_name", "station_id"):
        assert df[col].isna().sum() == 0, f"Column '{col}' contains nulls"


def test_f1_tedp_qcvn_bounds_and_aqi_categories(era5_paths: Era5Paths) -> None:
    """T1-F1-03: Verify QCVN pollutant bounds, AQI category labels, and time_slot buckets."""
    df = pd.read_csv(
        era5_paths.cleaned_tedp_province_csv,
        usecols=["pm25", "pm10", "aqi", "aqi_category", "time_slot", "hour", "is_weekend", "day_of_week"],
    )
    assert (df["pm25"] >= 0.0).all() and (df["pm25"] <= 500.0).all(), "pm25 out of QCVN [0, 500]"
    assert (df["pm10"] >= 0.0).all() and (df["pm10"] <= 600.0).all(), "pm10 out of QCVN [0, 600]"
    assert (df["aqi"] >= 0.0).all() and (df["aqi"] <= 500.0).all(), "aqi out of QCVN [0, 500]"

    assert set(df["aqi_category"].dropna().unique()) <= E2E_VALID_AQI_LABELS
    assert set(df["time_slot"].unique()) == E2E_VALID_TIME_SLOTS
    expected_weekend = (df["day_of_week"] >= 5).astype(int)
    assert (df["is_weekend"] == expected_weekend).all()


def test_f1_province_members_and_coverage_threshold(era5_paths: Era5Paths) -> None:
    """T1-F1-04: Verify 17 member stations across 11 provinces, >=80% coverage, and exclusion of late station."""
    assert era5_paths.province_members_csv.is_file(), f"Missing {era5_paths.province_members_csv}"
    assert era5_paths.province_coverage_csv.is_file(), f"Missing {era5_paths.province_coverage_csv}"

    members = pd.read_csv(era5_paths.province_members_csv, dtype=str)
    coverage = pd.read_csv(era5_paths.province_coverage_csv, dtype={"node_id": str, "province_id": str})

    assert len(members) == 17, f"Expected 17 filtered member stations, got {len(members)}"
    assert "BDi_KKXQ_KHITPH" not in set(members["station_code"]), "Late station BDi_KKXQ_KHITPH must be excluded"
    assert sorted(members["province_name"].unique().tolist()) == sorted(E2E_PROVINCE_NAMES)

    kept = coverage[coverage["pm25_coverage"] >= 0.80]
    excluded = coverage[coverage["pm25_coverage"] < 0.80]
    assert len(kept) == E2E_PROVINCE_COUNT, f"Expected {E2E_PROVINCE_COUNT} kept provinces, got {len(kept)}"
    assert sorted(kept["province_name"].tolist()) == sorted(E2E_PROVINCE_NAMES)
    assert (pd.to_datetime(kept["first_time"]) == pd.Timestamp(E2E_START_LOCAL)).all()
    assert (pd.to_datetime(kept["last_time"]) == pd.Timestamp(E2E_END_LOCAL)).all()
    assert (excluded["pm25_coverage"] < 0.80).all()


def test_f1_gap_flags_and_imputed_invariants(era5_paths: Era5Paths) -> None:
    """T1-F1-05: Verify gap/imputation flags and valid-station count consistency."""
    df = pd.read_csv(
        era5_paths.cleaned_tedp_province_csv,
        usecols=["pm25_imputed", "is_inserted", "n_stations_member", "n_stations_valid_pm25", "pm25_gap_hours"],
    )
    has_gap = df["pm25_gap_hours"] > 0
    is_ins = df["is_inserted"] == 1
    is_imp = df["pm25_imputed"] == 1
    assert (has_gap == is_ins).all(), "pm25_gap_hours > 0 disagrees with is_inserted == 1"
    assert (is_ins == is_imp).all(), "is_inserted == 1 disagrees with pm25_imputed == 1"
    assert ((df["n_stations_valid_pm25"] == 0) == is_ins).all(), "n_stations_valid_pm25 == 0 must match is_inserted == 1"
    assert (df["n_stations_valid_pm25"] <= df["n_stations_member"]).all()


# ==============================================================================
# F2: Bronze CDS ERA5 Download (5 Tests)
# ==============================================================================


def test_f2_era5_nc_files_exist_and_readable_unicode_safe(era5_paths: Era5Paths) -> None:
    """T1-F2-01: Verify NetCDF files exist in era5_cds_blh/ and load cleanly via RAM bytes."""
    nc_dir = era5_paths.bronze_era5_dir
    assert nc_dir.is_dir(), f"Missing ERA5 bronze directory: {nc_dir}"
    nc_files = sorted(nc_dir.glob("*.nc"))
    assert len(nc_files) >= 1, f"No .nc files found in {nc_dir}"

    for nc_path in nc_files:
        assert nc_path.stat().st_size > 1024, f"Corrupt/tiny NetCDF file: {nc_path}"
        ds = open_nc_readonly_memory(nc_path)
        try:
            assert len(ds.data_vars) >= 1, f"Empty NetCDF dataset: {nc_path}"
        finally:
            ds.close()


def test_f2_era5_nc_all_7_variables_present(era5_paths: Era5Paths) -> None:
    """T1-F2-02: Verify all 7 ERA5 single-level variables exist across era5_cds_blh/*.nc."""
    inv = collect_era5_nc_inventory(era5_paths.bronze_era5_dir)
    missing = [k for k, tset in inv["var_times"].items() if len(tset) == 0]
    assert not missing, f"Missing required ERA5 variables in {era5_paths.bronze_era5_dir}: {missing}"


def test_f2_era5_nc_utc_time_coverage_complete(era5_paths: Era5Paths) -> None:
    """T1-F2-03: Verify all 7 ERA5 vars span 2023-12-31 17:00 UTC .. 2026-06-30 16:00 UTC continuously."""
    inv = collect_era5_nc_inventory(era5_paths.bronze_era5_dir)
    expected_utc = set(pd.date_range(E2E_START_UTC, E2E_END_UTC, freq="h").to_pydatetime())
    assert len(expected_utc) == E2E_HOURS_PER_PROVINCE

    for var_key in E2E_ERA5_VAR_ALIASES:
        actual_utc = inv["var_times"][var_key]
        missing = expected_utc - actual_utc
        assert not missing, (
            f"ERA5 variable '{var_key}' missing {len(missing)} UTC hours "
            f"(sample: {sorted(missing)[:3]})"
        )


def test_f2_era5_nc_spatial_bbox_covers_all_11_centroids(era5_paths: Era5Paths) -> None:
    """T1-F2-04: Verify NetCDF lat/lon grid brackets all 11 Vietnam province centroids."""
    inv = collect_era5_nc_inventory(era5_paths.bronze_era5_dir)
    min_centroid_lat = min(p["latitude"] for p in E2E_PROVINCE_SPECS)
    max_centroid_lat = max(p["latitude"] for p in E2E_PROVINCE_SPECS)
    min_centroid_lon = min(p["longitude"] for p in E2E_PROVINCE_SPECS)
    max_centroid_lon = max(p["longitude"] for p in E2E_PROVINCE_SPECS)

    assert inv["lat_min"] <= min_centroid_lat, f"Grid lat_min {inv['lat_min']} > {min_centroid_lat}"
    assert inv["lat_max"] >= max_centroid_lat, f"Grid lat_max {inv['lat_max']} < {max_centroid_lat}"
    assert inv["lon_min"] <= min_centroid_lon, f"Grid lon_min {inv['lon_min']} > {min_centroid_lon}"
    assert inv["lon_max"] >= max_centroid_lon, f"Grid lon_max {inv['lon_max']} < {max_centroid_lon}"


def test_f2_era5_nc_raw_units_sanity(era5_paths: Era5Paths) -> None:
    """T1-F2-05: Verify raw NetCDF units (t2m/d2m Kelvin, sp Pa, tp m, blh m) in sample archive."""
    nc_files = sorted(era5_paths.bronze_era5_dir.glob("*.nc"))
    assert nc_files, "No .nc files available"

    checked_vars: set[str] = set()
    bounds = {
        "t2m": (265.0, 325.0),
        "d2m": (250.0, 320.0),
        "sp": (78000.0, 105000.0),
        "tp": (-1e-4, 0.5),
        "u10": (-60.0, 60.0),
        "v10": (-60.0, 60.0),
        "blh": (0.0, 6000.0),
    }

    for nc_path in nc_files:
        ds = open_nc_readonly_memory(nc_path)
        try:
            for short_key, (lo, hi) in bounds.items():
                if short_key in checked_vars:
                    continue
                vname = resolve_nc_var_name(ds, short_key)
                if vname is None:
                    continue
                arr = ds[vname].isel(latitude=slice(0, 20), longitude=slice(0, 20)).values.astype(np.float64)
                finite = arr[np.isfinite(arr)]
                assert len(finite) > 0, f"Variable {vname} in {nc_path.name} is all NaN"
                assert float(np.min(finite)) >= lo and float(np.max(finite)) <= hi, (
                    f"Raw {vname} out of expected physical/unit bounds [{lo}, {hi}]: "
                    f"[{np.min(finite)}, {np.max(finite)}]"
                )
                checked_vars.add(short_key)
        finally:
            ds.close()
        if len(checked_vars) == len(bounds):
            break

    assert checked_vars == set(bounds.keys()), f"Could not validate raw units for: {set(bounds) - checked_vars}"


# ==============================================================================
# F3: ERA5 Variable Extraction & Derivation (5 Tests)
# ==============================================================================


def test_f3_weather_csv_schema_cardinality_and_source(era5_paths: Era5Paths) -> None:
    """T1-F3-01: Verify weather_openmeteo_province_4y.csv has 240,768 rows, 19 cols, 100% era5_cds."""
    csv_path = era5_paths.weather_province_csv
    assert csv_path.is_file(), f"Missing {csv_path}"

    df = pd.read_csv(csv_path, dtype={"station_id": str, "station_code": str}, low_memory=False)
    assert list(df.columns) == E2E_SILVER_WEATHER_COLS, f"Column mismatch: {list(df.columns)}"
    assert len(df) == E2E_SILVER_ROWS, f"Expected {E2E_SILVER_ROWS} rows, got {len(df)}"
    assert df.isna().sum().sum() == 0, "weather_openmeteo_province_4y.csv contains NaNs"

    sources = set(df["weather_source"].unique())
    assert sources == {"era5_cds"}, f"Expected 100% weather_source == 'era5_cds', got {sources}"

    counts = df.groupby("province_name")["datetime"].nunique()
    assert len(counts) == E2E_PROVINCE_COUNT
    assert (counts == E2E_HOURS_PER_PROVINCE).all(), f"Per-province hour count mismatch: {counts.to_dict()}"


def test_f3_alduchov_eskridge_rh_formula_oracle(era5_paths: Era5Paths) -> None:
    """T1-F3-02: Verify relative_humidity_2m satisfies Alduchov-Eskridge (1996) Magnus formula."""
    df = pd.read_csv(
        era5_paths.weather_province_csv,
        usecols=["temperature_2m", "dew_point_2m", "relative_humidity_2m"],
    )
    assert (df["relative_humidity_2m"] >= 0.0).all() and (df["relative_humidity_2m"] <= 100.0).all()
    assert (df["dew_point_2m"] <= df["temperature_2m"] + 0.5).all(), "Dew point exceeds T by > 0.5 C"

    expected_rh = alduchov_eskridge_rh(df["temperature_2m"].to_numpy(), df["dew_point_2m"].to_numpy())
    abs_err = np.abs(df["relative_humidity_2m"].to_numpy() - expected_rh)
    assert float(np.mean(abs_err)) < 0.05, f"Mean Magnus RH discrepancy too high: {np.mean(abs_err)}"
    assert float(np.max(abs_err)) < 0.50, f"Max Magnus RH discrepancy too high: {np.max(abs_err)}"


def test_f3_era5_netcdf_to_csv_bilinear_parity(era5_paths: Era5Paths) -> None:
    """T1-F3-03: Verify sample dates across all 11 provinces match fresh NetCDF bilinear interpolation."""
    sample_times = [
        pd.Timestamp("2024-01-15 12:00:00"),
        pd.Timestamp("2025-07-15 06:00:00"),
        pd.Timestamp("2026-06-15 18:00:00"),
    ]
    oracle_df = extract_era5_weather_at_points(
        era5_paths.bronze_era5_dir, E2E_PROVINCE_SPECS, target_local_times=sample_times
    )
    csv_df = pd.read_csv(
        era5_paths.weather_province_csv,
        usecols=["province_name", "datetime", *E2E_WEATHER_COLS],
        parse_dates=["datetime"],
    )
    csv_sub = csv_df[csv_df["datetime"].isin(sample_times)].copy()
    merged = oracle_df.merge(csv_sub, on=["province_name", "datetime"], suffixes=("_oracle", "_csv"))
    assert len(merged) == len(sample_times) * E2E_PROVINCE_COUNT, (
        f"Expected {len(sample_times) * E2E_PROVINCE_COUNT} matched sample rows, got {len(merged)}"
    )

    for col in ("temperature_2m", "dew_point_2m", "surface_pressure", "precipitation", "wind_speed_10m", "boundary_layer_height"):
        max_diff = float(np.max(np.abs(merged[f"{col}_oracle"] - merged[f"{col}_csv"])))
        assert max_diff < 1e-2, f"Bilinear parity mismatch for '{col}': max_diff={max_diff}"


def test_f3_wind_speed_and_direction_meteorological_convention(era5_paths: Era5Paths) -> None:
    """T1-F3-04: Verify wind speed/direction bounds and inverse (u10, v10) vector parity against NetCDF."""
    sample_times = [pd.Timestamp("2024-06-15 12:00:00"), pd.Timestamp("2026-01-15 00:00:00")]
    oracle_df = extract_era5_weather_at_points(
        era5_paths.bronze_era5_dir, E2E_PROVINCE_SPECS, target_local_times=sample_times
    )
    csv_df = pd.read_csv(
        era5_paths.weather_province_csv,
        usecols=["province_name", "datetime", "wind_speed_10m", "wind_direction_10m"],
        parse_dates=["datetime"],
    )
    assert (csv_df["wind_speed_10m"] >= 0.0).all()
    assert (csv_df["wind_direction_10m"] >= 0.0).all() and (csv_df["wind_direction_10m"] <= 360.0).all()

    merged = oracle_df.merge(
        csv_df[csv_df["datetime"].isin(sample_times)],
        on=["province_name", "datetime"],
        suffixes=("_oracle", "_csv"),
    )
    assert len(merged) == len(sample_times) * E2E_PROVINCE_COUNT
    u_rec, v_rec = wind_speed_dir_to_uv(
        merged["wind_speed_10m_csv"].to_numpy(), merged["wind_direction_10m_csv"].to_numpy()
    )
    assert float(np.max(np.abs(u_rec - merged["u10"].to_numpy()))) < 5e-2
    assert float(np.max(np.abs(v_rec - merged["v10"].to_numpy()))) < 5e-2


def test_f3_metadata_grid_lat_lon_and_elevation_preserved(era5_paths: Era5Paths) -> None:
    """T1-F3-05: Verify constant grid_lat/lon, elevation (Lam Dong > 1000m), and 1-to-1 station IDs."""
    wea = pd.read_csv(
        era5_paths.weather_province_csv,
        usecols=["province_name", "station_id", "station_code", "grid_latitude", "grid_longitude", "elevation"],
        dtype={"station_id": str, "station_code": str},
    ).drop_duplicates()
    assert len(wea) == E2E_PROVINCE_COUNT, f"Expected 11 unique province metadata rows, got {len(wea)}"
    assert wea.isna().sum().sum() == 0

    spec_by_prov = {p["province_name"]: p for p in E2E_PROVINCE_SPECS}
    for _, row in wea.iterrows():
        spec = spec_by_prov[row["province_name"]]
        assert row["station_id"] == spec["station_id"]
        assert row["station_code"] == spec["station_code"]
        if row["province_name"] == "Lâm Đồng":
            assert row["elevation"] > 1000.0, f"Lâm Đồng elevation expected >1000m, got {row['elevation']}"
        else:
            assert row["elevation"] < 50.0, f"Lowland {row['province_name']} elevation expected <50m, got {row['elevation']}"
