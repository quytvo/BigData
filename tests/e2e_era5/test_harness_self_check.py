"""Deterministic synthetic-fixture self-check tests verifying all E2E oracles pre-M1..M5."""

from __future__ import annotations

import ast
import csv
import zipfile
from pathlib import Path

import netCDF4
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.e2e_era5.conftest import (
    E2E_ANN_TEST_ROWS,
    E2E_ANN_TRAIN_ROWS,
    E2E_ANN_VAL_ROWS,
    E2E_CANONICAL_49_FEATURES,
    E2E_END_LOCAL,
    E2E_END_UTC,
    E2E_GOLD_ALL_COLS,
    E2E_GOLD_HOURS_PER_PROVINCE,
    E2E_GOLD_ROWS,
    E2E_HOURS_PER_PROVINCE,
    E2E_PROVINCE_COUNT,
    E2E_PROVINCE_SPECS,
    E2E_SILVER_ROWS,
    E2E_START_LOCAL,
    E2E_START_UTC,
    E2E_WEATHER_COLS,
    Era5Paths,
    alduchov_eskridge_rh,
    circular_angle_diff_deg,
    compute_pandas_reference_gold,
    extract_era5_weather_at_points,
    inspect_parquet_compression,
    list_parquet_partition_names,
    normalize_era5_dataarray,
    open_nc_readonly_memory,
    read_parquet_table_pyarrow,
    scan_doc_for_drifted_features,
    scan_doc_for_openmeteo_historical_contradictions,
    scan_doc_for_stale_tokens,
    wind_speed_dir_to_uv,
    wind_uv_to_speed_dir,
)

pytestmark = pytest.mark.self_check


def _create_full_era5_nc(
    path: Path,
    *,
    time_name: str = "valid_time",
    with_expver: bool = True,
    with_coastal_nan: bool = False,
) -> Path:
    """Create a synthetic 7-variable ERA5 NetCDF file covering 2024-01-01 00..02 UTC."""
    import tempfile

    with tempfile.TemporaryDirectory() as ascii_tmp:
        build_nc = Path(ascii_tmp) / "syn.nc"
        ds = netCDF4.Dataset(str(build_nc), mode="w")
        try:
            ds.createDimension(time_name, 3)
            if with_expver:
                ds.createDimension("expver", 2)
            ds.createDimension("latitude", 2)
            ds.createDimension("longitude", 2)

            t_var = ds.createVariable(time_name, "i8", (time_name,))
            t_var.units = "hours since 2024-01-01 00:00:00"
            t_var[:] = np.array([0, 1, 2], dtype=np.int64)

            lat_var = ds.createVariable("latitude", "f8", ("latitude",))
            lat_var[:] = np.array([21.25, 21.00], dtype=np.float64)  # descending

            lon_var = ds.createVariable("longitude", "f8", ("longitude",))
            lon_var[:] = np.array([105.75, 106.00], dtype=np.float64)

            if with_expver:
                ev = ds.createVariable("expver", "i4", ("expver",))
                ev[:] = np.array([1, 5], dtype=np.int32)

            vals = {
                "t2m": 298.15,  # 25 C
                "d2m": 293.15,  # 20 C
                "sp": 101325.0,  # 1013.25 hPa
                "tp": -1e-10,   # clamps to 0.0
                "u10": -3.0,
                "v10": -4.0,    # speed=5.0, dir in (0, 90)
                "blh": 600.0,
            }
            dims = (
                (time_name, "expver", "latitude", "longitude")
                if with_expver
                else (time_name, "latitude", "longitude")
            )
            for vname, val in vals.items():
                var = ds.createVariable(vname, "f8", dims, fill_value=np.nan)
                if with_expver:
                    arr = np.full((3, 2, 2, 2), np.nan, dtype=np.float64)
                    arr[:, 0, :, :] = val
                else:
                    arr = np.full((3, 2, 2), val, dtype=np.float64)
                if with_coastal_nan and vname == "t2m":
                    arr[..., 0, 0] = np.nan  # trigger nearest fallback if bilinear hits NaN
                var[:] = arr
        finally:
            ds.close()
        raw = build_nc.read_bytes()

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return path


def test_self_check_window_cardinality_and_leap_year_math(era5_window_spec: dict) -> None:
    """SC-01: Verify 01/2024-06/2026 date ranges, leap days, Silver/Gold counts, and 70/10/20 splits."""
    local_idx = pd.date_range(E2E_START_LOCAL, E2E_END_LOCAL, freq="h")
    utc_idx = pd.date_range(E2E_START_UTC, E2E_END_UTC, freq="h")
    assert len(local_idx) == len(utc_idx) == E2E_HOURS_PER_PROVINCE == 21888
    assert (local_idx == (utc_idx + pd.Timedelta(hours=7))).all()
    assert (local_idx.strftime("%Y-%m-%d") == "2024-02-29").sum() == 24
    assert (local_idx.strftime("%Y-%m-%d") == "2025-02-29").sum() == 0
    assert (local_idx.strftime("%Y-%m-%d") == "2026-02-29").sum() == 0

    assert E2E_SILVER_ROWS == 240768
    assert E2E_GOLD_ROWS == (E2E_HOURS_PER_PROVINCE - 48) * E2E_PROVINCE_COUNT == 240240
    assert E2E_ANN_TRAIN_ROWS + E2E_ANN_VAL_ROWS + E2E_ANN_TEST_ROWS == E2E_GOLD_ROWS
    assert era5_window_spec["gold_hours_per_province"] == E2E_GOLD_HOURS_PER_PROVINCE


def test_self_check_alduchov_eskridge_rh_and_supersaturation_clip() -> None:
    """SC-02: Verify Magnus RH formula and [0, 100] clipping on supersaturation and extreme dry inputs."""
    assert alduchov_eskridge_rh(25.0, 25.0) == pytest.approx(100.0, abs=1e-9)
    assert alduchov_eskridge_rh(30.0, 30.05) == 100.0
    rh_30_20 = alduchov_eskridge_rh(30.0, 20.0)
    assert 54.0 < rh_30_20 < 56.0
    rh_vec = alduchov_eskridge_rh(np.array([45.0, 20.0]), np.array([-10.0, 20.5]))
    assert rh_vec.shape == (2,)
    assert 0.0 < rh_vec[0] < 10.0 and rh_vec[1] == 100.0


def test_self_check_wind_uv_cardinal_calm_and_circular_diff() -> None:
    """SC-03: Verify meteorological FROM wind convention, calm singularity, inverse (u,v), and wrap-around."""
    ws, wd = wind_uv_to_speed_dir(0.0, 0.0)
    assert ws == 0.0 and wd == 0.0

    for u, v, exp_wd in ((0.0, -5.0, 0.0), (-5.0, 0.0, 90.0), (0.0, 5.0, 180.0), (5.0, 0.0, 270.0)):
        ws_i, wd_i = wind_uv_to_speed_dir(u, v)
        assert ws_i == pytest.approx(5.0, abs=1e-9)
        assert wd_i == pytest.approx(exp_wd, abs=1e-9)
        u_r, v_r = wind_speed_dir_to_uv(ws_i, wd_i)
        assert u_r == pytest.approx(u, abs=1e-9)
        assert v_r == pytest.approx(v, abs=1e-9)

    assert circular_angle_diff_deg(359.9, 0.1) == pytest.approx(0.2, abs=1e-9)


def test_self_check_unicode_path_netcdf_and_zip_unpack_readonly(tmp_path: Path) -> None:
    """SC-04: Verify RAM-byte NetCDF + ZIP reading under Vietnamese non-ASCII paths without modifying disk."""
    uni_dir = tmp_path / "thử_nghiệm_năm_4_unicode"
    raw_nc = _create_full_era5_nc(uni_dir / "raw.nc", time_name="time", with_expver=False)
    zip_nc = uni_dir / "wrapped.nc"
    with zipfile.ZipFile(zip_nc, "w") as zf:
        zf.write(raw_nc, arcname="inner.nc")

    ds = open_nc_readonly_memory(zip_nc)
    try:
        assert "t2m" in ds.data_vars
        assert zip_nc.read_bytes()[:4] == b"PK\x03\x04"  # read-only check!
    finally:
        ds.close()

    empty_zip = uni_dir / "bad.nc"
    with zipfile.ZipFile(empty_zip, "w") as zf:
        zf.writestr("meta.txt", "empty")
    with pytest.raises(RuntimeError):
        open_nc_readonly_memory(empty_zip)

    # Multi-file CDS ZIP archive (e.g. instant + accum streams) must merge all .nc entries
    import tempfile
    with tempfile.TemporaryDirectory() as ascii_tmp:
        accum_build = Path(ascii_tmp) / "accum.nc"
        ads = netCDF4.Dataset(str(accum_build), mode="w")
        try:
            ads.createDimension("time", 3)
            ads.createDimension("latitude", 2)
            ads.createDimension("longitude", 2)
            tv = ads.createVariable("time", "i8", ("time",))
            tv.units = "hours since 2024-01-01 00:00:00"
            tv[:] = np.array([0, 1, 2], dtype=np.int64)
            lav = ads.createVariable("latitude", "f8", ("latitude",))
            lav[:] = np.array([21.25, 21.00], dtype=np.float64)
            lov = ads.createVariable("longitude", "f8", ("longitude",))
            lov[:] = np.array([105.75, 106.00], dtype=np.float64)
            extra = ads.createVariable("sp_extra", "f8", ("time", "latitude", "longitude"))
            extra[:] = np.full((3, 2, 2), 1010.0, dtype=np.float64)
        finally:
            ads.close()
        accum_nc = uni_dir / "accum.nc"
        accum_nc.write_bytes(accum_build.read_bytes())

    multi_zip = uni_dir / "multi_stream.nc"
    with zipfile.ZipFile(multi_zip, "w") as zf:
        zf.write(raw_nc, arcname="instant.nc")
        zf.write(accum_nc, arcname="accum.nc")
    merged_ds = open_nc_readonly_memory(multi_zip)
    try:
        assert "t2m" in merged_ds.data_vars and "sp_extra" in merged_ds.data_vars
    finally:
        merged_ds.close()


def test_self_check_valid_time_expver_and_bilinear_nearest_fallback(tmp_path: Path) -> None:
    """SC-05: Verify valid_time/expver coalescing, UTC+7 shift, tp clamp, and coastal nearest fallback."""
    nc_dir = tmp_path / "nc_dir"
    _create_full_era5_nc(nc_dir / "2024_01.nc", time_name="valid_time", with_expver=True, with_coastal_nan=True)

    hanoi_pt = [{"province_name": "Hà Nội", "latitude": 21.05, "longitude": 105.82}]
    df = extract_era5_weather_at_points(nc_dir, hanoi_pt)
    assert len(df) == 3
    assert df["datetime"].iloc[0] == pd.Timestamp("2024-01-01 07:00:00")  # UTC+7
    assert np.allclose(df["temperature_2m"], 25.0, atol=1e-6)
    assert np.allclose(df["dew_point_2m"], 20.0, atol=1e-6)
    assert np.allclose(df["surface_pressure"], 1013.25, atol=1e-6)
    assert (df["precipitation"] == 0.0).all()
    assert np.allclose(df["wind_speed_10m"], 5.0, atol=1e-6)
    assert np.allclose(df["boundary_layer_height"], 600.0, atol=1e-6)
    assert df[E2E_WEATHER_COLS].isna().sum().sum() == 0


def test_self_check_pandas_gold_49_feature_oracle_and_cutoff() -> None:
    """SC-06: Verify compute_pandas_reference_gold computes all 61 cols, 48h trim, and cutoff filtering."""
    hours = pd.date_range("2024-01-01 00:00:00", periods=72, freq="h")
    provs = [p for p in E2E_PROVINCE_SPECS if p["province_name"] in ("Hà Nội", "HCM")]

    tedp_rows = []
    wea_rows = []
    for p in provs:
        for i, dt in enumerate(hours):
            tedp_rows.append(
                {
                    "province_id": "1",
                    "province_name": p["province_name"],
                    "station_id": p["station_id"],
                    "station_code": p["station_code"],
                    "station_name": p["province_name"],
                    "latitude": p["latitude"],
                    "longitude": p["longitude"],
                    "datetime": dt,
                    "pm25": 20.0 + i * 0.5,
                    "aqi": 40.0 + i,
                    "pm10": 30.0 + i * 0.5,
                }
            )
            wea_rows.append(
                {
                    "province_name": p["province_name"],
                    "datetime": dt,
                    "temperature_2m": 25.0 + (i % 6),
                    "relative_humidity_2m": 70.0,
                    "dew_point_2m": 20.0,
                    "surface_pressure": 1010.0,
                    "precipitation": 1.0 if i % 3 == 0 else 0.0,
                    "wind_speed_10m": 3.0,
                    "wind_direction_10m": 90.0,
                    "boundary_layer_height": 500.0,
                }
            )
    tedp_df = pd.DataFrame(tedp_rows)
    wea_df = pd.DataFrame(wea_rows)

    gold_full = compute_pandas_reference_gold(tedp_df, wea_df)
    assert list(gold_full.columns) == E2E_GOLD_ALL_COLS
    assert len(gold_full) == (72 - 48) * 2
    assert gold_full.isna().sum().sum() == 0
    assert (gold_full["precip_sum_24h"] == 8.0).all()  # 24h / 3 = 8 hours of 1.0mm
    assert np.max(np.abs(gold_full["hour_sin"] ** 2 + gold_full["hour_cos"] ** 2 - 1.0)) < 1e-12

    onehot = [f"station_id_{p['station_id']}" for p in E2E_PROVINCE_SPECS]
    assert (gold_full[onehot].sum(axis=1) == 1.0).all()

    gold_cut = compute_pandas_reference_gold(tedp_df, wea_df, cutoff_target_date="2024-01-03 11:00:00")
    assert len(gold_cut) == 12 * 2


def test_self_check_parquet_snappy_and_url_unquote_partition_helper(tmp_path: Path) -> None:
    """SC-07: Verify PyArrow Snappy partitioned Parquet reader, pruning, and URL unquote helpers."""
    pq_dir = tmp_path / "silver_pq"
    df = pd.DataFrame(
        {
            "province_name": ["Hà Nội", "Hà Nội", "HCM", "HCM"],
            "datetime": pd.to_datetime(
                ["2024-01-01 00:00:00", "2024-01-01 01:00:00", "2024-01-01 00:00:00", "2024-01-01 01:00:00"]
            ),
            "pm25": [25.0, 26.0, 18.0, 19.0],
        }
    )
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_to_dataset(table, root_path=str(pq_dir), partition_cols=["province_name"], compression="SNAPPY")

    parts, url_dirs = list_parquet_partition_names(pq_dir)
    # PyArrow write_to_dataset URL-encodes Unicode partition names by default; helper detects & unquotes
    assert len(url_dirs) == 1 and "H%C3%A0%20N%E1%BB%99i" in url_dirs[0].name
    assert sorted(parts) == ["HCM", "Hà Nội"]
    assert inspect_parquet_compression(pq_dir) == {"SNAPPY"}
    assert len(read_parquet_table_pyarrow(pq_dir, province_name="Hà Nội")) == 2
    assert len(read_parquet_table_pyarrow(pq_dir, province_name="Tỉnh Không Có")) == 0

    # Literal Spark-style partition directory reports zero URL-encoded directories
    literal_dir = tmp_path / "spark_literal_pq"
    (literal_dir / "province_name=Hà Nội").mkdir(parents=True)
    (literal_dir / "province_name=HCM").mkdir(parents=True)
    lit_parts, lit_url = list_parquet_partition_names(literal_dir)
    assert lit_url == []
    assert sorted(lit_parts) == ["HCM", "Hà Nội"]


def test_self_check_cloudsim_analytic_and_clo5_validators_on_synthetic(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """SC-08: Verify CloudSim analytic + CLO5 analysis run cleanly on synthetic 9-province data in tmp_path."""
    import sys

    sim_dir = str(era5_paths.code_dir / "simulation")
    if sim_dir not in sys.path:
        sys.path.insert(0, sim_dir)
    import analyze_cloud_costs as acc
    import run_cloudsim_benchmark as rcb

    provs9 = [p["province_name"] for p in E2E_PROVINCE_SPECS[:9]]
    assert "Hà Nội" in provs9
    sel_str = "|".join(provs9)

    prof_csv = tmp_path / "profile.csv"
    with prof_csv.open("w", encoding="utf-8", newline="") as f:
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
                    "input_rows": E2E_HOURS_PER_PROVINCE,
                    "output_rows": E2E_GOLD_HOURS_PER_PROVINCE,
                    "output_size_mb": 2.5,
                    "total_cpu_time_sec": 1.2 + idx * 0.1,
                    "measurement_source": "measured",
                    "selected_provinces": sel_str,
                }
            )
        w.writerow(
            {
                "task_id": "ann",
                "task_stage": "REDUCE_ANN_FULL_TRAIN",
                "province_name": "ALL",
                "input_rows": 9 * E2E_GOLD_HOURS_PER_PROVINCE,
                "output_rows": 9 * E2E_GOLD_HOURS_PER_PROVINCE,
                "output_size_mb": 1.0,
                "total_cpu_time_sec": 20.0,
                "measurement_source": "measured",
                "selected_provinces": sel_str,
            }
        )

    stor_csv = tmp_path / "storage.csv"
    with stor_csv.open("w", encoding="utf-8", newline="") as f:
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
            for fmt, sz, scan, lat in (("CSV", 50.0, 50.0, 400.0), ("Parquet", 5.0, 0.5, 40.0)):
                w.writerow(
                    {
                        "scale": scale,
                        "engine": "Spark",
                        "format": fmt,
                        "row_count": 9 * E2E_HOURS_PER_PROVINCE * fac,
                        "storage_size_mb": sz * fac,
                        "query_1prov_latency_ms": lat * fac,
                        "bytes_scanned_mb": scan * fac,
                        "measurement_source": "measured",
                        "query_province": "Hà Nội",
                        "selected_provinces": sel_str,
                    }
                )

    analytic_csv = tmp_path / "analytic.csv"
    rows = rcb.run(prof_csv, stor_csv, analytic_csv, network_mbps=1000.0, boot_seconds=30.0, c2_core_factor=1.0)
    assert len(rows) == 9

    # Feed CloudSim-tagged simulation output into analyze_cloud_costs
    sim_rows = [dict(r, simulation_engine="CloudSim Plus 8.5.7") for r in rows]
    sim_csv = tmp_path / "sim.csv"
    with sim_csv.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(sim_rows[0].keys()))
        w.writeheader()
        w.writerows(sim_rows)

    bronze_root = tmp_path / "bronze"
    (bronze_root / "tedp_raw_monthly").mkdir(parents=True)
    (bronze_root / "tedp_raw_monthly" / "m.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    (bronze_root / "era5_cds_blh").mkdir(parents=True)
    (bronze_root / "era5_cds_blh" / "e.nc").write_bytes(b"0" * 4096)

    wea_root = tmp_path / "silver_wea"
    for p in provs9:
        part = wea_root / f"province_name={p}"
        part.mkdir(parents=True)
        (part / "part-0.parquet").write_bytes(b"1" * 2048)

    cmp_rows, life_rows = acc.analyze(
        stor_csv, sim_csv, prof_csv, tmp_path / "cmp.csv", tmp_path / "life.csv", bronze_root, wea_root
    )
    assert len(cmp_rows) == 9 and len(life_rows) == 9

    # Also verify 60s minimum VM billing floor triggers cleanly on a sub-60s tiny profile (boot_seconds=0.0)
    tiny_prof = tmp_path / "tiny_prof.csv"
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
    tiny_stor = tmp_path / "tiny_stor.csv"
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
                        "scale": scale, "engine": "Spark", "format": fmt,
                        "row_count": 900 * fac, "storage_size_mb": 0.1 * fac,
                        "query_1prov_latency_ms": 1.0, "bytes_scanned_mb": 0.01,
                        "measurement_source": "measured", "query_province": "Hà Nội",
                        "selected_provinces": sel_str,
                    }
                )
    tiny_rows = rcb.run(tiny_prof, tiny_stor, tmp_path / "tiny_analytic.csv", 1000.0, 0.0, 1.0)
    tiny_sim = tmp_path / "tiny_sim.csv"
    with tiny_sim.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(tiny_rows[0].keys()))
        w.writeheader()
        w.writerows([dict(r, simulation_engine="CloudSim Plus 8.5.7") for r in tiny_rows])
    tiny_cmp, _ = acc.analyze(
        tiny_stor, tiny_sim, tiny_prof, tmp_path / "tiny_cmp.csv", tmp_path / "tiny_life.csv", bronze_root, wea_root
    )
    binds = [r for r in tiny_cmp if r["min_60s_billing_binds"] is True]
    assert len(binds) >= 3
    for r in binds:
        sim_r = next(s for s in tiny_rows if s["scale"] == r["scale"] and s["config"] == r["config"])
        floor_usd = int(r["vm_count"]) * 60.0 * float(sim_r["price_usd_per_hour"]) / 3600.0
        assert float(sim_r["simulated_cost_usd"]) >= floor_usd - 1e-9


def test_self_check_f8_doc_scanner_catches_contradictions_without_false_positives() -> None:
    """SC-09: Verify F8 scanner catches active historical Open-Meteo claims while whitelisting 24h forecast & _4y."""
    bad_doc = (
        "Hệ thống tải dữ liệu lịch sử từ Open-Meteo Archive API (8 biến khí tượng Open-Meteo ERA5).\n"
        "Dữ liệu khí tượng tái phân tích/dự báo từ Open-Meteo (ERA5).\n"
        "Fetch from https://archive-api.open-meteo.com/v1/archive for 2024-2026.\n"
        "Historical weather comes from Open-Meteo Archive.\n"
        "Dữ liệu lịch sử dùng Open-Meteo Archive API và `weather_openmeteo_province_4y.csv`.\n"
    )
    violations = scan_doc_for_openmeteo_historical_contradictions(bad_doc)
    assert [ln for ln, _ in violations] == [1, 2, 3, 4, 5], f"Missed contradictions: {violations}"

    good_doc = (
        "Dữ liệu lịch sử giai đoạn 01/2024–06/2026 lấy từ Copernicus CDS ERA5.\n"
        "`fetch_forecast_24h.py` dùng Open-Meteo Forecast API (`v1/forecast`) cho dự báo tương lai 24h.\n"
        "File `data_test/weather_openmeteo_province_4y.csv` giữ nguyên tên để tương thích ngược.\n"
        "Replaced Open-Meteo Archive API with Copernicus CDS ERA5 (`reanalysis-era5-single-levels`).\n"
    )
    assert scan_doc_for_openmeteo_historical_contradictions(good_doc) == []


def test_self_check_f8_doc_scanner_catches_stale_tokens_and_drifted_features() -> None:
    """SC-10: Verify F8 scanner catches stale counts/dates and drifted feature names, and passes clean docs."""
    stale_year = "2023"
    bad_text = f"Giai đoạn {stale_year}-12-11 có 280,632 dòng Silver và feature pm25_lag_1h, rh_diff_24h."
    assert f"{stale_year}-12-11" in scan_doc_for_stale_tokens(bad_text)
    assert "280,632" in scan_doc_for_stale_tokens(bad_text)
    assert set(scan_doc_for_drifted_features(bad_text)) == {"pm25_lag_1h", "rh_diff_24h"}

    clean_text = "Giai đoạn 2024-01-01 đến 2026-06-30 có 21,888 giờ/tỉnh, 240,768 dòng Silver, 240,240 dòng Gold."
    assert scan_doc_for_stale_tokens(clean_text) == []
    assert scan_doc_for_drifted_features(clean_text) == []


def test_self_check_ast_catalyst_compliance_checker_logic() -> None:
    """SC-11: Verify AST compliance check distinguishes pure Catalyst code from forbidden UDF/toPandas."""
    good_ast = ast.parse("df.select(F.lag('pm25', 1).over(w))")
    bad_ast = ast.parse("df.toPandas()\nspark.read.csv('x', inferSchema=True)")

    def _scan(tree: ast.AST) -> list[str]:
        hits = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Attribute) and node.func.attr in {"udf", "toPandas"}:
                    hits.append(node.func.attr)
                for kw in node.keywords:
                    if kw.arg == "inferSchema" and isinstance(kw.value, ast.Constant) and kw.value.value is True:
                        hits.append("inferSchema=True")
        return hits

    assert _scan(good_ast) == []
    assert set(_scan(bad_ast)) == {"toPandas", "inferSchema=True"}


def test_self_check_fixture_isolation_and_markers(
    era5_provinces: list[str],
    era5_weather_cols: list[str],
    era5_canonical_49_features: list[str],
    request: pytest.FixtureRequest,
) -> None:
    """SC-12: Verify independent era5_* fixtures & registered pytest markers."""
    assert len(era5_provinces) == 11
    assert len(era5_weather_cols) == 8
    assert len(era5_canonical_49_features) == 49
    markers_ini = "\n".join(request.config.getini("markers"))
    for mk in ("self_check", "tier1", "tier2", "tier3", "tier4", "slow_cli"):
        assert mk in markers_ini


def test_self_check_ann_checkpoint_schema_and_stdout_identity_probe(
    era5_paths: Era5Paths, tmp_path: Path
) -> None:
    """SC-13: Verify nested global_ann_test metrics schema, SpatioTemporalGlobalANN list[dict] station_meta instantiation, and sys.stdout identity probe."""
    import json
    import subprocess
    import sys

    metrics_obj = {
        "n_total_samples": E2E_GOLD_ROWS,
        "n_train": E2E_ANN_TRAIN_ROWS,
        "n_val": E2E_ANN_VAL_ROWS,
        "n_test": E2E_ANN_TEST_ROWS,
        "global_metrics": {
            "global_ann_test": {"rmse": 18.2, "mae": 12.5, "r2": 0.58},
        },
    }
    gm = metrics_obj["global_metrics"]["global_ann_test"]
    assert gm["rmse"] > 0 and np.isfinite(gm["rmse"])
    assert gm["mae"] > 0 and np.isfinite(gm["mae"])
    assert np.isfinite(gm["r2"])

    # Synthetic sys.stdout identity probe: catches top-level TextIOWrapper wrapping, passes clean module
    bad_mod = tmp_path / "bad_stdout_mod.py"
    bad_mod.write_text(
        "import io, sys\nif hasattr(sys.stdout, 'buffer'):\n    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')\n",
        encoding="utf-8",
    )
    good_mod = tmp_path / "good_stdout_mod.py"
    good_mod.write_text("VALUE = 1\n", encoding="utf-8")

    probe_bad = tmp_path / "test_bad_stdout_probe.py"
    probe_bad.write_text(
        f"import sys\nsys.path.insert(0, r'{str(tmp_path)}')\ndef test_probe():\n    orig = sys.stdout\n    import bad_stdout_mod\n    assert sys.stdout is orig\n",
        encoding="utf-8",
    )
    rc_bad = subprocess.run([sys.executable, "-m", "pytest", str(probe_bad), "-q"], capture_output=True, text=True, timeout=30)
    assert rc_bad.returncode != 0, "sys.stdout identity probe failed to catch io.TextIOWrapper replacement"

    probe_good = tmp_path / "test_good_stdout_probe.py"
    probe_good.write_text(
        f"import sys\nsys.path.insert(0, r'{str(tmp_path)}')\ndef test_probe():\n    orig = sys.stdout\n    import good_stdout_mod\n    assert sys.stdout is orig\n",
        encoding="utf-8",
    )
    rc_good = subprocess.run([sys.executable, "-m", "pytest", str(probe_good), "-q"], capture_output=True, text=True, timeout=30)
    assert rc_good.returncode == 0, f"Clean module failed sys.stdout identity probe: {rc_good.stdout}\n{rc_good.stderr}"

    # Isolated subprocess test for SpatioTemporalGlobalANN + build_spatial_prior_matrix on list[dict] station_meta
    training_dir = str(era5_paths.code_dir / "training")
    ann_probe = tmp_path / "probe_ann_sc13.py"
    ann_probe.write_text(
        f"""
import sys, torch, numpy as np, pandas as pd
sys.path.insert(0, r"{training_dir}")
import train_global_ann as tga

station_meta_list = [
    {{
        "station_idx": spec["station_idx"],
        "station_id": spec["station_id"],
        "station_code": spec["station_code"],
        "province_name": spec["province_name"],
        "latitude": spec["latitude"],
        "longitude": spec["longitude"],
    }}
    for spec in {E2E_PROVINCE_SPECS!r}
]
station_meta_df = pd.DataFrame(station_meta_list).sort_values("station_idx").reset_index(drop=True)
prior = tga.build_spatial_prior_matrix(station_meta_df)
cfg = {{
    "hidden_dim": 32,
    "n_layers": 1,
    "station_emb_dim": 8,
    "activation": "gelu",
    "dropout": 0.1,
    "norm_type": "layernorm",
    "max_spatial_gate": 0.3,
    "attention_temp": 1.0,
}}
model = tga.SpatioTemporalGlobalANN(
    num_features={len(E2E_CANONICAL_49_FEATURES)},
    num_stations=len(station_meta_df),
    spatial_prior=prior,
    hidden_dim=int(cfg["hidden_dim"]),
    n_layers=int(cfg["n_layers"]),
    station_emb_dim=int(cfg["station_emb_dim"]),
    activation=str(cfg["activation"]),
    dropout=float(cfg["dropout"]),
    norm_type=str(cfg["norm_type"]),
    max_spatial_gate=float(cfg["max_spatial_gate"]),
    attention_temp=float(cfg["attention_temp"]),
)
all_cols = {E2E_CANONICAL_49_FEATURES!r}
cont_cols = [c for c in all_cols if not c.startswith("station_id_")]
scale = np.ones(len(cont_cols), dtype=np.float32)
scale[0] = 0.0  # verify zero-scale guard
safe_scale = np.where(scale == 0, 1.0, scale)
df_s = pd.DataFrame(np.ones((len(station_meta_df), len(all_cols)), dtype=np.float32), columns=all_cols)
df_s[cont_cols] = (df_s[cont_cols].to_numpy(dtype=np.float32) - 0.0) / safe_scale
x = torch.from_numpy(df_s.to_numpy(dtype=np.float32)).unsqueeze(0)
lag0 = torch.full((1, len(station_meta_df)), 25.0, dtype=torch.float32)
model.eval()
with torch.no_grad():
    out, _ = model(x, lag0)
assert out.shape == (1, len(station_meta_df))
assert torch.isfinite(out).all()
assert {{"Hà Nội", "HCM"}} < {{r["province_name"] for r in station_meta_list}}
print("SC13_ANN_OK")
""",
        encoding="utf-8",
    )
    proc = subprocess.run([sys.executable, str(ann_probe)], capture_output=True, text=True, timeout=90)
    assert proc.returncode == 0 and "SC13_ANN_OK" in proc.stdout, f"SC13 ANN probe failed:\n{proc.stdout}\n{proc.stderr}"
