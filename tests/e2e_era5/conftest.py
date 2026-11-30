"""Independent fixtures, specs, and opaque-box oracle helpers for tests/e2e_era5/.

CRITICAL ISOLATION RULES:
1. NEVER import from `tests/conftest.py` (which belongs to M4 and may contain
   different fixture names/constants).
2. NEVER import `code/training/train_global_ann.py`, `code/crawl_data/fetch_forecast_24h.py`,
   or `code/crawl_data/test2.py` at top level or inside the outer pytest process
   (top-level `sys.stdout` wrapping breaks pytest's capture).
3. All fixtures are prefixed with `era5_` to prevent collisions with `tests/conftest.py`.
4. All tests are strictly read-only on `lakehouse_storage/`, `data_test/`, `output/`,
   `code/`, and `docs/`. Temporary outputs go exclusively into `tmp_path`.
"""

from __future__ import annotations

import io
import math
import os
import re
import urllib.parse
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import netCDF4
import numpy as np
import pandas as pd
import pyarrow.dataset as pa_ds
import pyarrow.parquet as pq
import pytest
import xarray as xr

# ==============================================================================
# Pytest Marker Registration & Subprocess Guard
# ==============================================================================


def pytest_configure(config: pytest.Config) -> None:
    """Register E2E markers without creating a conflicting root pytest.ini."""
    config.addinivalue_line(
        "markers",
        "self_check: Deterministic synthetic-fixture tests validating E2E oracles pre-M1..M5.",
    )
    config.addinivalue_line(
        "markers",
        "tier1: Tier 1 equivalence-class functional tests for features F1-F8.",
    )
    config.addinivalue_line(
        "markers",
        "tier2: Tier 2 boundary value analysis (BVA) and negative tests for features F1-F8.",
    )
    config.addinivalue_line(
        "markers",
        "tier3: Tier 3 pairwise cross-feature integration tests across F1-F8.",
    )
    config.addinivalue_line(
        "markers",
        "tier4: Tier 4 realistic end-to-end application & workload scenarios.",
    )
    config.addinivalue_line(
        "markers",
        "slow_cli: Subprocess CLI execution tests (du_bao.py, pytest tests/, CloudSim analytic).",
    )


def assert_not_f7_subprocess() -> None:
    """Prevent accidental recursive pytest execution inside F7 subprocesses."""
    if os.environ.get("E2E_F7_SUBPROCESS") == "1":
        pytest.fail("Recursive invocation detected inside E2E_F7_SUBPROCESS=1.")


# ==============================================================================
# Authoritative Locked Specifications (01/2024–06/2026, Asia/Bangkok UTC+7)
# ==============================================================================

E2E_PROJECT_ROOT = Path(__file__).resolve().parents[2]

E2E_START_LOCAL = "2024-01-01 00:00:00"
E2E_END_LOCAL = "2026-06-30 23:00:00"
E2E_START_UTC = "2023-12-31 17:00:00"
E2E_END_UTC = "2026-06-30 16:00:00"

E2E_GOLD_ORIGIN_START = "2024-01-02 00:00:00"
E2E_GOLD_ORIGIN_END = "2026-06-29 23:00:00"
E2E_GOLD_TARGET_START = "2024-01-03 00:00:00"
E2E_GOLD_TARGET_END = "2026-06-30 23:00:00"

E2E_DAYS = 912  # 366 (2024 leap) + 365 (2025) + 181 (Jan-Jun 2026)
E2E_HOURS_PER_PROVINCE = 21888
E2E_PROVINCE_COUNT = 11
E2E_SILVER_ROWS = E2E_HOURS_PER_PROVINCE * E2E_PROVINCE_COUNT  # 240,768

E2E_GOLD_HOURS_PER_PROVINCE = 21840  # 21,888 - 48 boundary trim
E2E_GOLD_ROWS = E2E_GOLD_HOURS_PER_PROVINCE * E2E_PROVINCE_COUNT  # 240,240

# 70 / 10 / 20 temporal split on 21,840 Gold timestamps
E2E_ANN_TRAIN_STEPS = 15288
E2E_ANN_VAL_STEPS = 2184
E2E_ANN_TEST_STEPS = 4368
E2E_ANN_TRAIN_ROWS = E2E_ANN_TRAIN_STEPS * E2E_PROVINCE_COUNT  # 168,168
E2E_ANN_VAL_ROWS = E2E_ANN_VAL_STEPS * E2E_PROVINCE_COUNT  # 24,024
E2E_ANN_TEST_ROWS = E2E_ANN_TEST_STEPS * E2E_PROVINCE_COUNT  # 48,048

# 9 Core Provinces for CloudSim / Workload / Storage Benchmark
E2E_CORE9_COUNT = 9
E2E_CORE9_SILVER_ROWS = E2E_HOURS_PER_PROVINCE * E2E_CORE9_COUNT  # 196,992
E2E_CORE9_GOLD_ROWS = E2E_GOLD_HOURS_PER_PROVINCE * E2E_CORE9_COUNT  # 196,560

E2E_LAT_MIN = 10.5391
E2E_LAT_MAX = 21.301503
E2E_LON_MIN = 105.81825
E2E_LON_MAX = 109.2198

E2E_WEATHER_COLS: List[str] = [
    "temperature_2m",
    "relative_humidity_2m",
    "dew_point_2m",
    "surface_pressure",
    "precipitation",
    "wind_speed_10m",
    "wind_direction_10m",
    "boundary_layer_height",
]

E2E_SILVER_WEATHER_COLS: List[str] = [
    "station_id",
    "station_code",
    "station_name",
    "province_name",
    "latitude",
    "longitude",
    "grid_latitude",
    "grid_longitude",
    "elevation",
    "datetime",
    *E2E_WEATHER_COLS,
    "weather_source",
]

E2E_SILVER_TEDP_COLS: List[str] = [
    "province_id",
    "province_name",
    "station_id",
    "station_code",
    "station_name",
    "latitude",
    "longitude",
    "datetime",
    "pm25",
    "aqi",
    "pm10",
    "pm25_imputed",
    "pm10_imputed",
    "aqi_imputed",
    "year",
    "month",
    "day",
    "hour",
    "day_of_week",
    "day_name",
    "is_weekend",
    "date",
    "time_slot",
    "aqi_category",
    "province_extracted",
    "station_short_name",
    "is_inserted",
    "n_stations_member",
    "n_stations_valid_pm25",
    "pm25_gap_hours",
]

E2E_BRONZE_RAW_COLS: List[str] = [
    "province_id",
    "province_name",
    "station_id",
    "station_code",
    "station_name",
    "latitude",
    "longitude",
    "datetime",
    "pm25",
    "aqi",
    "pm10",
]

E2E_PROVINCE_SPECS: List[Dict[str, Any]] = [
    {
        "station_idx": 0,
        "province_name": "Bắc Ninh",
        "station_id": "28429342215451431160939106654",
        "station_code": "PROV_BAC_NINH",
        "latitude": 21.301503,
        "longitude": 106.226030,
        "n_stations": 1,
    },
    {
        "station_idx": 1,
        "province_name": "Gia Lai",
        "station_id": "28429342215451431160939106668",
        "station_code": "PROV_GIA_LAI",
        "latitude": 13.785100,
        "longitude": 109.219800,
        "n_stations": 1,
    },
    {
        "station_idx": 2,
        "province_name": "HCM",
        "station_id": "28429342215451431160939106697_hcm",
        "station_code": "PROV_HCM",
        "latitude": 10.763325,
        "longitude": 106.842100,
        "n_stations": 4,
    },
    {
        "station_idx": 3,
        "province_name": "Hà Nội",
        "station_id": "28429342215451431160939106671",
        "station_code": "PROV_HA_NOI",
        "latitude": 21.004150,
        "longitude": 105.818250,
        "n_stations": 2,
    },
    {
        "station_idx": 4,
        "province_name": "Hưng Yên",
        "station_id": "28429342215451431160939106677",
        "station_code": "PROV_HUNG_YEN",
        "latitude": 20.559800,
        "longitude": 106.201200,
        "n_stations": 2,
    },
    {
        "station_idx": 5,
        "province_name": "Hải Phòng",
        "station_id": "28429342215451431160939106674",
        "station_code": "PROV_HAI_PHONG",
        "latitude": 20.938100,
        "longitude": 106.335700,
        "n_stations": 1,
    },
    {
        "station_idx": 6,
        "province_name": "Lâm Đồng",
        "station_id": "28429342215451431160939106682",
        "station_code": "PROV_LAM_DONG",
        "latitude": 11.952700,
        "longitude": 108.429800,
        "n_stations": 1,
    },
    {
        "station_idx": 7,
        "province_name": "Ninh Bình",
        "station_id": "28429342215451431160939106688",
        "station_code": "PROV_NINH_BINH",
        "latitude": 20.536000,
        "longitude": 105.916500,
        "n_stations": 1,
    },
    {
        "station_idx": 8,
        "province_name": "Quảng Ngãi",
        "station_id": "28429342215451431160939106694",
        "station_code": "PROV_QUANG_NGAI",
        "latitude": 15.121000,
        "longitude": 108.804100,
        "n_stations": 1,
    },
    {
        "station_idx": 9,
        "province_name": "Tây Ninh",
        "station_id": "28429342215451431160939106700",
        "station_code": "PROV_TAY_NINH",
        "latitude": 10.539100,
        "longitude": 106.404500,
        "n_stations": 1,
    },
    {
        "station_idx": 10,
        "province_name": "Đà Nẵng",
        "station_id": "28429342215451431160939106662",
        "station_code": "PROV_DA_NANG",
        "latitude": 15.812150,
        "longitude": 108.323050,
        "n_stations": 2,
    },
]

E2E_PROVINCE_NAMES: List[str] = [p["province_name"] for p in E2E_PROVINCE_SPECS]
E2E_CANONICAL_STATION_IDS: List[str] = [p["station_id"] for p in E2E_PROVINCE_SPECS]

E2E_CANONICAL_49_FEATURES: List[str] = [
    "pm25_lag0", "pm25_lag1", "pm25_lag3", "pm25_lag6", "pm25_lag12", "pm25_lag24",
    "pm25_roll6", "pm25_roll24",
    "pm25_diff_1h", "pm25_diff_24h", "pm25_std24",
    "pm10_lag0", "aqi_lag0",
    *E2E_WEATHER_COLS,
    "wind_dir_sin", "wind_dir_cos", "dew_point_deficit", "ventilation_coef",
    "temp_diff_24h", "pressure_diff_24h", "pblh_diff_24h", "precip_sum_24h",
    "hour", "day_of_week",
    "hour_sin", "hour_cos", "dow_sin", "dow_cos",
    "latitude_norm", "longitude_norm",
    "is_weekend",
    *[f"station_id_{st_id}" for st_id in E2E_CANONICAL_STATION_IDS],
]

E2E_GOLD_EXTRA_9_FEATURES: List[str] = [
    "blh_mean_24h",
    "blh_min_24h",
    "wind_mean_24h",
    "vent_mean_24h",
    "rh_mean_24h",
    "rain_hours_24h",
    "pm25_lag48",
    "day_of_year_sin",
    "day_of_year_cos",
]

E2E_GOLD_ALL_COLS: List[str] = [
    "station_id",
    "station_code",
    "station_name",
    "province_id",
    "latitude",
    "longitude",
    "origin_time",
    "target_time",
    "datetime",
    "station_idx",
    "y",
    *E2E_CANONICAL_49_FEATURES,
    *E2E_GOLD_EXTRA_9_FEATURES,
    "province_name",
]

E2E_ERA5_VAR_ALIASES: Dict[str, Tuple[str, ...]] = {
    "t2m": ("t2m", "2m_temperature"),
    "d2m": ("d2m", "2m_dewpoint_temperature"),
    "sp": ("sp", "surface_pressure"),
    "tp": ("tp", "total_precipitation"),
    "u10": ("u10", "10m_u_component_of_wind"),
    "v10": ("v10", "10m_v_component_of_wind"),
    "blh": ("blh", "boundary_layer_height"),
}

E2E_VALID_AQI_LABELS = {"Tot", "Trung binh", "Kem", "Xau", "Rat xau", "Nguy hai"}
E2E_VALID_TIME_SLOTS = {
    "night (0-6h)",
    "morning (6-12h)",
    "afternoon (12-18h)",
    "evening (18-24h)",
}
E2E_VALID_DU_BAO_LEVELS = {
    "Tốt (Good)",
    "Trung bình (Moderate)",
    "Kém (Unhealthy for Sensitive)",
    "Xấu - Haze (Unhealthy)",
    "Rất xấu / Nguy hại (Very Unhealthy)",
}


@dataclass(frozen=True)
class Era5Paths:
    root: Path
    code_dir: Path
    data_test_dir: Path
    lakehouse_dir: Path
    bronze_dir: Path
    bronze_tedp_monthly_dir: Path
    bronze_tedp_hourly_csv: Path
    bronze_cleaned_tedp_csv: Path
    bronze_era5_dir: Path
    cleaned_tedp_province_csv: Path
    weather_province_csv: Path
    province_members_csv: Path
    province_coverage_csv: Path
    silver_station_dir: Path
    silver_province_dir: Path
    silver_weather_dir: Path
    gold_features_dir: Path
    output_dir: Path
    global_ann_dir: Path
    best_ann_model_pt: Path
    metrics_json: Path
    predictions_csv: Path
    epoch_history_csv: Path
    lakehouse_report_txt: Path
    cloudsim_dir: Path
    workload_profile_csv: Path
    storage_benchmark_csv: Path
    cloudsim_results_csv: Path
    cost_comparison_csv: Path
    storage_lifecycle_csv: Path
    spark_storage_benchmark_csv: Path
    gnn_npy: Path
    gnn_cities_txt: Path
    docs_dir: Path
    readme_md: Path
    changelog_md: Path
    tests_dir: Path


def build_era5_paths(root: Path = E2E_PROJECT_ROOT) -> Era5Paths:
    lakehouse = root / "lakehouse_storage"
    bronze = lakehouse / "bronze"
    silver = lakehouse / "silver"
    gold = lakehouse / "gold"
    data_test = root / "data_test"
    output = root / "output"
    global_ann = output / "global_ann_4y"
    cloudsim = output / "cloudsim_benchmark"
    return Era5Paths(
        root=root,
        code_dir=root / "code",
        data_test_dir=data_test,
        lakehouse_dir=lakehouse,
        bronze_dir=bronze,
        bronze_tedp_monthly_dir=bronze / "tedp_raw_monthly",
        bronze_tedp_hourly_csv=bronze / "tedp_aqi_pm25_hourly.csv",
        bronze_cleaned_tedp_csv=bronze / "cleaned_tedp.csv",
        bronze_era5_dir=bronze / "era5_cds_blh",
        cleaned_tedp_province_csv=data_test / "cleaned_tedp_province_4y.csv",
        weather_province_csv=data_test / "weather_openmeteo_province_4y.csv",
        province_members_csv=data_test / "province_station_members_4y.csv",
        province_coverage_csv=data_test / "province_coverage_4y.csv",
        silver_station_dir=silver / "tedp_station",
        silver_province_dir=silver / "tedp_province",
        silver_weather_dir=silver / "weather_province",
        gold_features_dir=gold / "global_ann_features",
        output_dir=output,
        global_ann_dir=global_ann,
        best_ann_model_pt=global_ann / "best_ann_model.pt",
        metrics_json=global_ann / "metrics.json",
        predictions_csv=global_ann / "predictions.csv",
        epoch_history_csv=global_ann / "epoch_history.csv",
        lakehouse_report_txt=output / "lakehouse_verification_report.txt",
        cloudsim_dir=cloudsim,
        workload_profile_csv=cloudsim / "workload_profile.csv",
        storage_benchmark_csv=cloudsim / "storage_benchmark.csv",
        cloudsim_results_csv=cloudsim / "cloudsim_results.csv",
        cost_comparison_csv=cloudsim / "cost_comparison.csv",
        storage_lifecycle_csv=cloudsim / "storage_lifecycle.csv",
        spark_storage_benchmark_csv=cloudsim / "spark_storage_benchmark.csv",
        gnn_npy=root / "previous_project" / "pm2.5" / "data" / "vietnam_4y.npy",
        gnn_cities_txt=root / "previous_project" / "pm2.5" / "data" / "vietnam_cities.txt",
        docs_dir=root / "docs",
        readme_md=root / "README.md",
        changelog_md=root / "docs" / "era5_migration_changelog.md",
        tests_dir=root / "tests",
    )


# ==============================================================================
# Fixtures (all prefixed with `era5_`)
# ==============================================================================


@pytest.fixture(scope="session")
def era5_paths() -> Era5Paths:
    return build_era5_paths(E2E_PROJECT_ROOT)


@pytest.fixture(scope="session")
def era5_window_spec() -> Dict[str, Any]:
    return {
        "start_local": E2E_START_LOCAL,
        "end_local": E2E_END_LOCAL,
        "start_utc": E2E_START_UTC,
        "end_utc": E2E_END_UTC,
        "gold_origin_start": E2E_GOLD_ORIGIN_START,
        "gold_origin_end": E2E_GOLD_ORIGIN_END,
        "gold_target_start": E2E_GOLD_TARGET_START,
        "gold_target_end": E2E_GOLD_TARGET_END,
        "days": E2E_DAYS,
        "hours_per_province": E2E_HOURS_PER_PROVINCE,
        "province_count": E2E_PROVINCE_COUNT,
        "silver_rows": E2E_SILVER_ROWS,
        "gold_hours_per_province": E2E_GOLD_HOURS_PER_PROVINCE,
        "gold_rows": E2E_GOLD_ROWS,
        "ann_train_rows": E2E_ANN_TRAIN_ROWS,
        "ann_val_rows": E2E_ANN_VAL_ROWS,
        "ann_test_rows": E2E_ANN_TEST_ROWS,
    }


@pytest.fixture(scope="session")
def era5_province_specs() -> List[Dict[str, Any]]:
    return [dict(item) for item in E2E_PROVINCE_SPECS]


@pytest.fixture(scope="session")
def era5_provinces() -> List[str]:
    return list(E2E_PROVINCE_NAMES)


@pytest.fixture(scope="session")
def era5_weather_cols() -> List[str]:
    return list(E2E_WEATHER_COLS)


@pytest.fixture(scope="session")
def era5_canonical_49_features() -> List[str]:
    return list(E2E_CANONICAL_49_FEATURES)


# ==============================================================================
# Pure-Python Meteorological & Mathematical Oracles
# ==============================================================================


def alduchov_eskridge_rh(temp_c: np.ndarray | float, dew_c: np.ndarray | float) -> np.ndarray | float:
    """Alduchov & Eskridge (1996) Magnus RH (%) clipped to [0.0, 100.0]."""
    t_arr = np.asarray(temp_c, dtype=np.float64)
    td_arr = np.asarray(dew_c, dtype=np.float64)
    exponent = (17.625 * td_arr / (243.04 + td_arr)) - (17.625 * t_arr / (243.04 + t_arr))
    rh = np.clip(100.0 * np.exp(exponent), 0.0, 100.0)
    if np.ndim(temp_c) == 0 and np.ndim(dew_c) == 0:
        return float(rh)
    return rh


def wind_uv_to_speed_dir(
    u10: np.ndarray | float, v10: np.ndarray | float
) -> Tuple[np.ndarray | float, np.ndarray | float]:
    """Convert (u10, v10) m/s to (wind_speed_10m, meteorological FROM direction in [0, 360))."""
    u_arr = np.asarray(u10, dtype=np.float64)
    v_arr = np.asarray(v10, dtype=np.float64)
    ws = np.hypot(u_arr, v_arr)
    calm = (u_arr == 0.0) & (v_arr == 0.0)
    wd = np.degrees(np.arctan2(-u_arr, -v_arr)) % 360.0
    wd = np.where(calm, 0.0, wd)
    if np.ndim(u10) == 0 and np.ndim(v10) == 0:
        return float(ws), float(wd)
    return ws, wd


def wind_speed_dir_to_uv(
    ws: np.ndarray | float, wd_deg: np.ndarray | float
) -> Tuple[np.ndarray | float, np.ndarray | float]:
    """Inverse meteorological wind check: u10 = -ws*sin(rad), v10 = -ws*cos(rad)."""
    ws_arr = np.asarray(ws, dtype=np.float64)
    rad = np.deg2rad(np.asarray(wd_deg, dtype=np.float64))
    u10 = -ws_arr * np.sin(rad)
    v10 = -ws_arr * np.cos(rad)
    if np.ndim(ws) == 0 and np.ndim(wd_deg) == 0:
        return float(u10), float(v10)
    return u10, v10


def circular_angle_diff_deg(a: np.ndarray | float, b: np.ndarray | float) -> np.ndarray | float:
    """Shortest angular difference on [0, 360) circle (handles 359.9 vs 0.1)."""
    diff = np.abs((np.asarray(a, dtype=np.float64) - np.asarray(b, dtype=np.float64) + 180.0) % 360.0 - 180.0)
    if np.ndim(a) == 0 and np.ndim(b) == 0:
        return float(diff)
    return diff


# ==============================================================================
# Read-Only Unicode-Safe NetCDF & ZIP Helpers
# ==============================================================================


def open_nc_readonly_memory(nc_path: Path) -> xr.Dataset:
    """Read a NetCDF (or CDS ZIP-wrapped NetCDF) strictly in memory without mutating disk.

    Handles non-ASCII Windows paths (e.g. `d:\\năm 4\\...`) by loading raw bytes
    into Python RAM before passing to `netCDF4.Dataset(..., memory=...)`.
    """
    raw_bytes = nc_path.read_bytes()
    if raw_bytes[:4] == b"PK\x03\x04":
        with zipfile.ZipFile(io.BytesIO(raw_bytes), "r") as zf:
            nc_names = sorted(n for n in zf.namelist() if n.endswith(".nc"))
            if not nc_names:
                raise RuntimeError(f"ZIP archive {nc_path} contains no .nc file: {zf.namelist()}")
            if len(nc_names) == 1:
                raw_bytes = zf.read(nc_names[0])
                nc4_ds = netCDF4.Dataset(nc_names[0], mode="r", memory=raw_bytes)
                return xr.open_dataset(xr.backends.NetCDF4DataStore(nc4_ds))
            loaded_parts: List[xr.Dataset] = []
            for inner_name in nc_names:
                inner_bytes = zf.read(inner_name)
                nc4_sub = netCDF4.Dataset(inner_name, mode="r", memory=inner_bytes)
                sub_ds = xr.open_dataset(xr.backends.NetCDF4DataStore(nc4_sub))
                try:
                    loaded_parts.append(sub_ds.load())
                finally:
                    sub_ds.close()
            return xr.merge(loaded_parts, compat="override")
    nc4_ds = netCDF4.Dataset(nc_path.name, mode="r", memory=raw_bytes)
    store = xr.backends.NetCDF4DataStore(nc4_ds)
    return xr.open_dataset(store)


def normalize_era5_dataarray(da: xr.DataArray) -> xr.DataArray:
    """Normalize CDS `valid_time`/`expver`/singleton dims and sort lat/lon ascending."""
    if "valid_time" in da.dims and "time" not in da.dims:
        da = da.rename({"valid_time": "time"})
    if "expver" in da.dims:
        merged_ev = da.isel(expver=0, drop=True)
        for idx in range(1, da.sizes["expver"]):
            merged_ev = merged_ev.combine_first(da.isel(expver=idx, drop=True))
        da = merged_ev
    for dim in list(da.dims):
        if dim not in ("time", "latitude", "longitude") and da.sizes[dim] == 1:
            da = da.isel({dim: 0}, drop=True)
    if "latitude" in da.dims and da.latitude.values[0] > da.latitude.values[-1]:
        da = da.sortby("latitude")
    if "longitude" in da.dims and da.longitude.values[0] > da.longitude.values[-1]:
        da = da.sortby("longitude")
    return da


def resolve_nc_var_name(ds: xr.Dataset, canonical_short: str) -> Optional[str]:
    """Return matching DataArray name in `ds` for canonical short name (e.g., `t2m`)."""
    candidates = E2E_ERA5_VAR_ALIASES.get(canonical_short, (canonical_short,))
    for cand in candidates:
        if cand in ds.data_vars:
            return cand
    return None


def interpolate_era5_at_point(
    da: xr.DataArray, lat: float, lon: float
) -> Tuple[pd.DatetimeIndex, np.ndarray]:
    """Bilinear interpolation (`linear` with `nearest` NaN fallback) + UTC+7 local time."""
    da_norm = normalize_era5_dataarray(da)
    interp_da = da_norm.interp(latitude=lat, longitude=lon, method="linear")
    vals = interp_da.values.astype(np.float64)
    if np.isnan(vals).any():
        nearest_vals = da_norm.sel(latitude=lat, longitude=lon, method="nearest").values.astype(np.float64)
        vals = np.where(np.isnan(vals), nearest_vals, vals)
    utc_idx = pd.to_datetime(da_norm["time"].values)
    local_idx = utc_idx + pd.Timedelta(hours=7)
    return local_idx, vals


def extract_era5_weather_at_points(
    nc_dir: Path,
    points: Sequence[Dict[str, Any]],
    target_local_times: Optional[Sequence[pd.Timestamp]] = None,
) -> pd.DataFrame:
    """Opaque-box NetCDF -> 8 canonical WEATHER_COLS extraction & conversion oracle."""
    nc_files = sorted(nc_dir.glob("*.nc"))
    if not nc_files:
        raise FileNotFoundError(f"No .nc files found in {nc_dir}")

    target_set = set(pd.to_datetime(list(target_local_times))) if target_local_times is not None else None
    per_var_frames: Dict[str, List[pd.DataFrame]] = {k: [] for k in E2E_ERA5_VAR_ALIASES}

    for nc_path in nc_files:
        ds = open_nc_readonly_memory(nc_path)
        try:
            for short_key in E2E_ERA5_VAR_ALIASES:
                var_name = resolve_nc_var_name(ds, short_key)
                if var_name is None:
                    continue
                da_norm = normalize_era5_dataarray(ds[var_name])
                utc_idx = pd.to_datetime(da_norm["time"].values)
                local_idx = utc_idx + pd.Timedelta(hours=7)

                if target_set is not None:
                    mask = local_idx.isin(target_set)
                    if not mask.any():
                        continue
                    da_norm = da_norm.isel(time=np.where(mask)[0])
                    local_idx = local_idx[mask]

                for pt in points:
                    lat = float(pt["latitude"])
                    lon = float(pt["longitude"])
                    interp_da = da_norm.interp(latitude=lat, longitude=lon, method="linear")
                    vals = interp_da.values.astype(np.float64)
                    if np.isnan(vals).any():
                        nearest = da_norm.sel(latitude=lat, longitude=lon, method="nearest").values.astype(np.float64)
                        vals = np.where(np.isnan(vals), nearest, vals)
                    per_var_frames[short_key].append(
                        pd.DataFrame(
                            {
                                "province_name": pt["province_name"],
                                "datetime": local_idx,
                                short_key: vals,
                            }
                        )
                    )
        finally:
            ds.close()

    missing_vars = [k for k, frames in per_var_frames.items() if not frames]
    if missing_vars:
        raise ValueError(f"Missing ERA5 variables across {nc_dir}: {missing_vars}")

    merged: Optional[pd.DataFrame] = None
    for short_key, frames in per_var_frames.items():
        var_df = (
            pd.concat(frames, ignore_index=True)
            .drop_duplicates(subset=["province_name", "datetime"], keep="last")
        )
        merged = var_df if merged is None else merged.merge(
            var_df, on=["province_name", "datetime"], how="inner"
        )

    assert merged is not None
    merged["temperature_2m"] = merged["t2m"] - 273.15
    merged["dew_point_2m"] = merged["d2m"] - 273.15
    merged["relative_humidity_2m"] = alduchov_eskridge_rh(
        merged["temperature_2m"].to_numpy(), merged["dew_point_2m"].to_numpy()
    )
    merged["surface_pressure"] = merged["sp"] / 100.0
    merged["precipitation"] = np.maximum(0.0, merged["tp"] * 1000.0)
    ws, wd = wind_uv_to_speed_dir(merged["u10"].to_numpy(), merged["v10"].to_numpy())
    merged["wind_speed_10m"] = ws
    merged["wind_direction_10m"] = wd
    merged["boundary_layer_height"] = merged["blh"]
    return merged.sort_values(["province_name", "datetime"]).reset_index(drop=True)


def collect_era5_nc_inventory(nc_dir: Path) -> Dict[str, Any]:
    """Scan all *.nc in `nc_dir` and summarize readable files, variables, UTC times, and bbox."""
    nc_files = sorted(nc_dir.glob("*.nc"))
    var_times: Dict[str, set] = {k: set() for k in E2E_ERA5_VAR_ALIASES}
    lat_min, lat_max = math.inf, -math.inf
    lon_min, lon_max = math.inf, -math.inf
    file_stats: List[Dict[str, Any]] = []

    for nc_path in nc_files:
        ds = open_nc_readonly_memory(nc_path)
        try:
            lats = ds["latitude"].values.astype(np.float64)
            lons = ds["longitude"].values.astype(np.float64)
            lat_min = min(lat_min, float(np.min(lats)))
            lat_max = max(lat_max, float(np.max(lats)))
            lon_min = min(lon_min, float(np.min(lons)))
            lon_max = max(lon_max, float(np.max(lons)))

            found_vars: List[str] = []
            for short_key in E2E_ERA5_VAR_ALIASES:
                vname = resolve_nc_var_name(ds, short_key)
                if vname is not None:
                    found_vars.append(short_key)
                    da_norm = normalize_era5_dataarray(ds[vname])
                    t_vals = pd.to_datetime(da_norm["time"].values)
                    var_times[short_key].update(t_vals.to_pydatetime())

            file_stats.append(
                {
                    "name": nc_path.name,
                    "size_bytes": nc_path.stat().st_size,
                    "vars": found_vars,
                }
            )
        finally:
            ds.close()

    return {
        "files": file_stats,
        "var_times": var_times,
        "lat_min": lat_min,
        "lat_max": lat_max,
        "lon_min": lon_min,
        "lon_max": lon_max,
    }


# ==============================================================================
# Read-Only Parquet & Partition Helpers (PyArrow, No Spark JVM)
# ==============================================================================


def list_parquet_partition_names(parquet_dir: Path) -> Tuple[List[str], List[Path]]:
    """Return unquoted partition names and any invalid `%20`-encoded directories on disk."""
    part_dirs = sorted(p for p in parquet_dir.iterdir() if p.is_dir() and "=" in p.name)
    raw_names = [p.name for p in part_dirs]
    url_encoded_dirs = [p for p in part_dirs if "%" in p.name]
    decoded_values = [urllib.parse.unquote(name.split("=", 1)[1]) for name in raw_names]
    return decoded_values, url_encoded_dirs


def read_parquet_table_pyarrow(
    parquet_dir: Path,
    province_name: Optional[str] = None,
    columns: Optional[Sequence[str]] = None,
) -> pd.DataFrame:
    """Read partitioned Parquet table via PyArrow without spawning Spark JVM."""
    filters = [("province_name", "==", province_name)] if province_name is not None else None
    df = pd.read_parquet(parquet_dir, engine="pyarrow", columns=list(columns) if columns else None, filters=filters)
    if "province_name" in df.columns:
        df["province_name"] = df["province_name"].astype(str)
    for dt_col in ("datetime", "origin_time", "target_time"):
        if dt_col in df.columns:
            s = pd.to_datetime(df[dt_col])
            if getattr(s.dt, "tz", None) is not None:
                s = s.dt.tz_convert("UTC").dt.tz_localize(None)
            df[dt_col] = s
    return df


def inspect_parquet_compression(parquet_dir: Path) -> set[str]:
    """Return distinct Parquet compression codecs across all row groups in `parquet_dir`."""
    codecs: set[str] = set()
    dataset = pa_ds.dataset(parquet_dir, format="parquet", partitioning="hive")
    for frag in dataset.get_fragments():
        meta = pq.read_metadata(frag.path)
        for rg_idx in range(meta.num_row_groups):
            rg = meta.row_group(rg_idx)
            for col_idx in range(rg.num_columns):
                codecs.add(str(rg.column(col_idx).compression).upper())
    return codecs


# ==============================================================================
# Pure Pandas Gold 49-Feature Reference Oracle
# ==============================================================================


def compute_pandas_reference_gold(
    tedp_df: pd.DataFrame,
    weather_df: pd.DataFrame,
    cutoff_target_date: Optional[str] = None,
) -> pd.DataFrame:
    """Compute canonical 49 features + y from Silver TEDP & Weather DataFrames."""
    tedp = tedp_df.copy()
    weather = weather_df.copy()
    tedp["datetime"] = pd.to_datetime(tedp["datetime"])
    weather["datetime"] = pd.to_datetime(weather["datetime"])
    tedp["province_name"] = tedp["province_name"].astype(str)
    weather["province_name"] = weather["province_name"].astype(str)
    tedp["station_id"] = tedp["station_id"].astype(str)
    tedp["province_id"] = tedp["province_id"].astype(str)

    wea_renamed = weather[
        ["province_name", "datetime"] + E2E_WEATHER_COLS
    ].rename(columns={c: f"cur_{c}" for c in E2E_WEATHER_COLS})

    merged = (
        tedp[
            [
                "station_id",
                "station_code",
                "station_name",
                "province_id",
                "province_name",
                "latitude",
                "longitude",
                "datetime",
                "pm25",
                "aqi",
                "pm10",
            ]
        ]
        .merge(wea_renamed, on=["province_name", "datetime"], how="inner")
        .sort_values(["province_name", "datetime"])
        .reset_index(drop=True)
    )

    station_idx_map = {p["station_id"]: p["station_idx"] for p in E2E_PROVINCE_SPECS}
    lat_span = E2E_LAT_MAX - E2E_LAT_MIN
    lon_span = E2E_LON_MAX - E2E_LON_MIN

    parts: List[pd.DataFrame] = []
    for _, grp in merged.groupby("province_name", sort=False):
        g = grp.sort_values("datetime").reset_index(drop=True)
        out = pd.DataFrame(index=g.index)
        out["station_id"] = g["station_id"]
        out["station_code"] = g["station_code"]
        out["station_name"] = g["station_name"]
        out["province_id"] = g["province_id"]
        out["latitude"] = g["latitude"].astype(np.float64)
        out["longitude"] = g["longitude"].astype(np.float64)
        out["origin_time"] = g["datetime"]
        out["target_time"] = g["datetime"].shift(-24)
        out["datetime"] = g["datetime"]
        out["station_idx"] = g["station_id"].map(station_idx_map).fillna(0).astype(np.int32)
        out["y"] = g["pm25"].shift(-24).astype(np.float64)

        for lag in (0, 1, 3, 6, 12, 24):
            out[f"pm25_lag{lag}"] = g["pm25"].shift(lag).astype(np.float64)

        out["pm25_roll6"] = g["pm25"].rolling(6, min_periods=6).mean().astype(np.float64)
        out["pm25_roll24"] = g["pm25"].rolling(24, min_periods=24).mean().astype(np.float64)
        out["pm25_diff_1h"] = (g["pm25"] - g["pm25"].shift(1)).astype(np.float64)
        out["pm25_diff_24h"] = (g["pm25"] - g["pm25"].shift(24)).astype(np.float64)
        out["pm25_std24"] = g["pm25"].rolling(24, min_periods=24).std(ddof=1).fillna(0.0)
        # Preserve NaN before index 23 where min_periods=24 isn't satisfied
        out.loc[g["pm25"].rolling(24, min_periods=24).count() < 24, "pm25_std24"] = np.nan

        out["pm10_lag0"] = g["pm10"].astype(np.float64)
        out["aqi_lag0"] = g["aqi"].astype(np.float64)

        for wcol in E2E_WEATHER_COLS:
            out[wcol] = g[f"cur_{wcol}"].shift(-24).astype(np.float64)

        out["wind_dir_sin"] = np.sin(np.deg2rad(out["wind_direction_10m"]))
        out["wind_dir_cos"] = np.cos(np.deg2rad(out["wind_direction_10m"]))
        out["dew_point_deficit"] = out["temperature_2m"] - out["dew_point_2m"]
        out["ventilation_coef"] = out["wind_speed_10m"] * out["boundary_layer_height"]
        out["temp_diff_24h"] = out["temperature_2m"] - g["cur_temperature_2m"]
        out["pressure_diff_24h"] = out["surface_pressure"] - g["cur_surface_pressure"]
        out["pblh_diff_24h"] = out["boundary_layer_height"] - g["cur_boundary_layer_height"]

        # Forward 24h precipitation sum & 6 trajectory integrals: rowsBetween(1, 24)
        fwd_precip = (
            g["cur_precipitation"]
            .iloc[::-1]
            .rolling(24, min_periods=24)
            .sum()
            .iloc[::-1]
            .shift(-1)
        )
        out["precip_sum_24h"] = fwd_precip.astype(np.float64)
        out["blh_mean_24h"] = g["cur_boundary_layer_height"].rolling(24, min_periods=24).mean().shift(-24).astype(np.float64)
        out["blh_min_24h"] = g["cur_boundary_layer_height"].rolling(24, min_periods=24).min().shift(-24).astype(np.float64)
        out["wind_mean_24h"] = g["cur_wind_speed_10m"].rolling(24, min_periods=24).mean().shift(-24).astype(np.float64)
        vent_cur = g["cur_wind_speed_10m"] * g["cur_boundary_layer_height"]
        out["vent_mean_24h"] = vent_cur.rolling(24, min_periods=24).mean().shift(-24).astype(np.float64)
        out["rh_mean_24h"] = g["cur_relative_humidity_2m"].rolling(24, min_periods=24).mean().shift(-24).astype(np.float64)
        rain_flag = np.where(g["cur_precipitation"].isna(), np.nan, (g["cur_precipitation"] > 0.1).astype(np.float64))
        out["rain_hours_24h"] = pd.Series(rain_flag, index=g.index).rolling(24, min_periods=24).sum().shift(-24).astype(np.float64)
        out["pm25_lag48"] = g["pm25"].shift(48).astype(np.float64)

        out["hour"] = out["target_time"].dt.hour.astype(np.float64)
        out["day_of_week"] = out["target_time"].dt.dayofweek.astype(np.float64)
        out["hour_sin"] = np.sin(2.0 * math.pi * out["hour"] / 24.0)
        out["hour_cos"] = np.cos(2.0 * math.pi * out["hour"] / 24.0)
        out["dow_sin"] = np.sin(2.0 * math.pi * out["day_of_week"] / 7.0)
        out["dow_cos"] = np.cos(2.0 * math.pi * out["day_of_week"] / 7.0)
        doy = out["target_time"].dt.dayofyear.to_numpy(dtype=np.float64)
        doy_angle = 2.0 * math.pi * (doy - 1.0) / 365.25
        out["day_of_year_sin"] = np.sin(doy_angle)
        out["day_of_year_cos"] = np.cos(doy_angle)

        out["latitude_norm"] = 2.0 * (out["latitude"] - E2E_LAT_MIN) / lat_span - 1.0
        out["longitude_norm"] = 2.0 * (out["longitude"] - E2E_LON_MIN) / lon_span - 1.0
        out["is_weekend"] = (out["day_of_week"] >= 5.0).astype(np.float64)

        for st_id in E2E_CANONICAL_STATION_IDS:
            out[f"station_id_{st_id}"] = (out["station_id"] == st_id).astype(np.float64)

        out["province_name"] = g["province_name"]
        out = out.dropna(subset=["pm25_lag24", "y"]).reset_index(drop=True)
        parts.append(out)

    gold_df = pd.concat(parts, ignore_index=True)
    if cutoff_target_date:
        gold_df = gold_df[gold_df["target_time"] <= pd.Timestamp(cutoff_target_date)].reset_index(drop=True)
    return gold_df[E2E_GOLD_ALL_COLS]


# ==============================================================================
# False-Positive-Free F8 Documentation Audit Oracle
# ==============================================================================

# Constructed dynamically so tests contain zero raw legacy range strings while checking absence
_STALE_YEAR = "2023"
_STALE_OLD_END_YEAR = "2026"
STALE_DOC_TOKENS = (
    f"{_STALE_YEAR}-12-11",
    f"11/12/{_STALE_YEAR}",
    f"{_STALE_OLD_END_YEAR}-11-07",
    f"07/11/{_STALE_OLD_END_YEAR}",
    "25,512",
    "25.512",
    "25512",
    "280,632",
    "280.632",
    "280632",
    "280,104",
    "280.104",
    "280104",
    "279,840",
    "279.840",
    "279840",
)

DRIFTED_FEATURE_TOKENS = (
    "pm25_lag_1h",
    "day_of_year_sin",
    "rh_diff_24h",
)

# Contradictory historical Open-Meteo archive patterns (regexes)
HISTORICAL_OPENMETEO_RE = re.compile(
    r"(open-meteo\s+archive(?:\s+api)?"
    r"|archive-api\.open-meteo\.com"
    r"|archive\+forecast_fill"
    r"|open-meteo\s+historical\s+weather"
    r"|8\s+biến\s+khí\s+tượng\s+open-meteo\s*\(?\s*era5\s*\)?"
    r"|open-meteo\s*\(?\s*era5\s*\)?"
    r"|dữ\s+liệu\s+(?:khí\s+tượng\s+)?lịch\s+sử[^.\n]{0,60}open-meteo"
    r"|tải\s+khí\s+tượng[^.\n]{0,60}fetch_openmeteo_weather\.py)",
    re.IGNORECASE,
)

# Safe filenames and live 24h forecast spans stripped before checking HISTORICAL_OPENMETEO_RE
SAFE_OPENMETEO_SPAN_RE = re.compile(
    r"(fetch_forecast_24h\.py"
    r"|https?://api\.open-meteo\.com/v1/forecast[^\s)\]`\"']*"
    r"|v1/forecast"
    r"|openmeteo_forecast_next_24h(?:\.csv)?"
    r"|openmeteo_weather_bridge_72h(?:\.csv)?"
    r"|weather_openmeteo_province_4y\.csv"
    r"|open-meteo\s+forecast\s+api"
    r"|dự\s+báo\s+(?:tương\s+lai\s+)?24h[^\n.]{0,60}open-meteo)",
    re.IGNORECASE,
)

# Whitelisted lines explicitly describing historical replacement / migration notes
WHITELIST_OPENMETEO_LINE_RE = re.compile(
    r"(thay\s+thế\s+(?:toàn\s+bộ\s+)?(?:bộ\s+)?(?:dữ\s+liệu\s+)?(?:nguồn\s+)?open-meteo"
    r"|replaced\s+(?:the\s+)?(?:historical\s+)?open-meteo"
    r"|trước\s+(?:đây|migration|khi\s+chuyển))",
    re.IGNORECASE,
)


def scan_doc_for_stale_tokens(text: str) -> List[str]:
    """Return any stale legacy window/row-count tokens found in `text`."""
    hits: List[str] = []
    for tok in STALE_DOC_TOKENS:
        if re.search(rf"(?<!\d){re.escape(tok)}(?!\d)", text):
            hits.append(tok)
    return hits


def scan_doc_for_openmeteo_historical_contradictions(text: str) -> List[Tuple[int, str]]:
    """Return `(line_no, line)` for active contradictory historical Open-Meteo claims."""
    violations: List[Tuple[int, str]] = []
    for idx, line in enumerate(text.splitlines(), start=1):
        if WHITELIST_OPENMETEO_LINE_RE.search(line):
            continue
        sanitized = SAFE_OPENMETEO_SPAN_RE.sub(" ", line)
        if HISTORICAL_OPENMETEO_RE.search(sanitized):
            violations.append((idx, line.strip()))
    return violations


def scan_doc_for_drifted_features(text: str) -> List[str]:
    """Return drifted feature names absent from canonical 49 features."""
    return [tok for tok in DRIFTED_FEATURE_TOKENS if tok in text]
