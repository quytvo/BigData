"""
Automated verification tests for Bronze Layer v2 Improvements
(`bronze_improvement_plan.md` v2):
- #4: Per-Station Watermark v2 (2h/6h/12h/48h late stations + failed-station protection)
- #5/#6/#7: Append-only incremental batching (O(dN) write), SHA-256, Atomic Commit Manifest,
  crash recovery (orphan batch ignored), and 11-column `--compact`
- #8: Circuit Breaker, Schema Validation & Quarantine DLQ (preserving valid PM205=None),
  plus Open-Meteo `VariablesLength()` guard
- #9/#10/#11: Real `h5py` chunk-aligned extraction on `era5_3d_merged_all.nc` (1.23 GB) with
  `psutil` Peak RSS guard, sidecar `_weather_provenance.json`, and `validate_area_covers_stations()`
"""

from __future__ import annotations

import gc
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import psutil
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CRAWL_DIR = PROJECT_ROOT / "code" / "crawl_data"
if str(CRAWL_DIR) not in sys.path:
    sys.path.insert(0, str(CRAWL_DIR))

import fetch_era5_cds_weather as era5  # noqa: E402
import fetch_openmeteo_weather as omw  # noqa: E402
import test2  # noqa: E402


def _make_api_record(station_id: str, dt_str: str, pm25=45.0, aqi=90.0, pm10=60.0):
    return {
        "stationId": station_id,
        "getTime": dt_str,
        "data": {"PM205": pm25, "aqi": aqi, "PM10": pm10},
    }


def test_per_station_watermark_recovers_late_stations_and_protects_failed(monkeypatch, tmp_path: Path):
    """#4: Stations delayed 2h/6h/12h/48h must all be recovered 100%; failed station watermark must NOT advance."""
    now_dt = datetime(2026, 6, 30, 23, 0, 0)
    st_wms = {
        "ST_2H": (now_dt - timedelta(hours=2)).strftime("%Y-%m-%d %H:%M:%S"),
        "ST_6H": (now_dt - timedelta(hours=6)).strftime("%Y-%m-%d %H:%M:%S"),
        "ST_12H": (now_dt - timedelta(hours=12)).strftime("%Y-%m-%d %H:%M:%S"),
        "ST_48H": (now_dt - timedelta(hours=48)).strftime("%Y-%m-%d %H:%M:%S"),
        "ST_FAIL": (now_dt - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S"),
    }
    test2.save_watermark(
        last_event_time=st_wms["ST_2H"],
        total_records=100,
        lookback_hours=6,
        watermark_path=tmp_path / "_tedp_watermark.json",
        station_watermarks=st_wms,
    )

    provinces = [{"province_id": "P1", "province_name": "Hà Nội"}]
    stations = [
        {
            "province_id": "P1",
            "station_id": sid,
            "station_code": sid,
            "station_name": f"Hà Nội: {sid}",
            "latitude": 21.0,
            "longitude": 105.8,
        }
        for sid in st_wms
    ]

    seen_windows: dict[str, list[tuple[str, str]]] = {}

    def fake_get_hourly_aqi(batch, start_str, end_str):
        for sid in batch:
            seen_windows.setdefault(str(sid), []).append((start_str, end_str))
        if "ST_FAIL" in [str(s) for s in batch]:
            return None  # simulate persistent API failure for ST_FAIL
        out = []
        for sid in batch:
            out.append(_make_api_record(str(sid), "2026-06-30 23:00:00", pm25=55.0))
        return out

    monkeypatch.setattr(test2, "get_provinces", lambda: provinces)
    monkeypatch.setattr(test2, "get_stations", lambda: stations)
    monkeypatch.setattr(test2, "get_hourly_aqi", fake_get_hourly_aqi)
    monkeypatch.setattr(test2, "REQUEST_DELAY", 0.0)

    res = test2.crawl_incremental(
        lookback_hours=6,
        end_str="2026-06-30T23:59:59",
        bronze_dir=tmp_path,
        failure_threshold=10,
    )
    assert res["status"] == "committed"
    # Verify ST_48H was queried starting 54h ago (48h lag + 6h lookback), NOT clipped by ST_2H!
    st48_earliest = min(s for s, _ in seen_windows["ST_48H"])
    assert st48_earliest <= "2026-06-28T17:00:00"

    wm_after = test2.load_watermark(tmp_path / "_tedp_watermark.json")
    assert wm_after["schema_version"] == 2
    assert wm_after["last_event_time"] == "2026-06-30 23:00:00"
    for sid in ("ST_2H", "ST_6H", "ST_12H", "ST_48H"):
        assert wm_after["station_watermarks"][sid] == "2026-06-30 23:00:00"
    # ST_FAIL failed -> its watermark MUST NOT advance
    assert wm_after["station_watermarks"]["ST_FAIL"] == st_wms["ST_FAIL"]


def test_append_only_manifest_crash_recovery_and_compact_11_cols(monkeypatch, tmp_path: Path):
    """#5/#6/#7: Append-only avoids full rewrite, verifies SHA-256, ignores orphan batch, compacts to 11 cols."""
    # Seed a large-ish master Bronze CSV (~5,000 rows)
    base_times = pd.date_range("2026-01-01 00:00:00", periods=5000, freq="h")
    base_df = pd.DataFrame({
        "province_id": "P1",
        "province_name": "Hà Nội",
        "station_id": "ST1",
        "station_code": "HN_01",
        "station_name": "Hà Nội: Trạm 1",
        "latitude": 21.0,
        "longitude": 105.8,
        "datetime": base_times.strftime("%Y-%m-%d %H:%M:%S"),
        "pm25": 40.0,
        "aqi": 80.0,
        "pm10": 55.0,
    })
    master_csv = tmp_path / "tedp_aqi_pm25_hourly.csv"
    base_df.to_csv(master_csv, index=False, encoding="utf-8-sig")
    master_size = master_csv.stat().st_size
    test2.init_watermark_from_bronze(lookback_hours=6, bronze_dir=tmp_path)

    # Plant an uncommitted orphan batch file (simulating crash before manifest commit)
    inc_dir = tmp_path / "tedp_incremental"
    inc_dir.mkdir(parents=True, exist_ok=True)
    orphan_path = inc_dir / "batch_ORPHAN_CRASH.csv"
    orphan_df = base_df.iloc[:1].copy()
    orphan_df["datetime"] = "2026-12-31 23:00:00"
    orphan_df["pm25"] = 999.0
    orphan_df.to_csv(orphan_path, index=False, encoding="utf-8-sig")

    # Mock incremental fetch returning 10 new rows
    new_records = [
        _make_api_record("ST1", (base_times[-1] + timedelta(hours=k)).strftime("%Y-%m-%d %H:%M:%S"), pm25=50.0 + k)
        for k in range(1, 11)
    ]
    monkeypatch.setattr(test2, "get_provinces", lambda: [{"province_id": "P1", "province_name": "Hà Nội"}])
    monkeypatch.setattr(test2, "get_stations", lambda: [{
        "province_id": "P1", "station_id": "ST1", "station_code": "HN_01",
        "station_name": "Hà Nội: Trạm 1", "latitude": 21.0, "longitude": 105.8,
    }])
    monkeypatch.setattr(test2, "get_hourly_aqi", lambda batch, s, e: new_records)
    monkeypatch.setattr(test2, "REQUEST_DELAY", 0.0)

    res = test2.crawl_incremental(
        lookback_hours=6,
        end_str=(base_times[-1] + timedelta(hours=12)).strftime("%Y-%m-%dT%H:%M:%S"),
        bronze_dir=tmp_path,
    )
    assert res["status"] == "committed"
    assert res["new_rows"] == 10
    # Write Amplification check: incremental write must be tiny compared to master CSV
    assert res["bytes_written"] < master_size * 0.05

    manifest = test2.load_manifest(tmp_path / "_bronze_manifest.json")
    assert len(manifest["batches"]) == 1
    batch_file = tmp_path / manifest["batches"][0]["relative_path"]
    assert test2.compute_file_sha256(batch_file) == manifest["batches"][0]["sha256"]

    # Compact must merge committed batch, ignore orphan batch (999.0), and keep strictly 11 RAW_COLUMNS
    c_res = test2.compact_bronze(bronze_dir=tmp_path, verify_checksum=True)
    assert c_res["compacted_batches"] == 1
    assert c_res["total_rows"] == 5010
    compacted_df = pd.read_csv(master_csv)
    assert list(compacted_df.columns) == test2.RAW_COLUMNS
    assert "2026-12-31 23:00:00" not in set(compacted_df["datetime"])


def test_circuit_breaker_quarantine_dlq_and_openmeteo_schema_guard(tmp_path: Path):
    """#8: CircuitBreaker opens at threshold; bad JSON goes to _quarantine; valid PM205=None preserved."""
    cb = test2.CircuitBreaker(failure_threshold=5)
    for _ in range(4):
        cb.record_failure()
    assert not cb.is_open
    with pytest.raises(test2.CircuitBreakerOpenError):
        cb.record_failure()
    assert cb.is_open

    station_lookup = {
        "ST1": {
            "province_id": "P1", "province_name": "Hà Nội", "station_id": "ST1",
            "station_code": "HN_01", "station_name": "HN", "latitude": 21.0, "longitude": 105.8,
        }
    }
    mixed_records = [
        _make_api_record("ST1", "2026-06-30 10:00:00", pm25=42.0),          # valid
        _make_api_record("ST1", "2026-06-30 11:00:00", pm25=None, aqi=80),  # valid sensor-offline null
        {"stationId": "ST1", "data": {"PM205": 30.0}},                      # missing getTime -> quarantine
        _make_api_record("ST1", "not-a-date", pm25=30.0),                   # invalid date -> quarantine
        _make_api_record("ST1", "2026-06-30 12:00:00", pm25="bad_str"),     # non-numeric -> quarantine
        "not_a_dict",                                                        # wrong type -> quarantine
    ]
    q_rows = []
    valid_rows = test2.validate_and_parse_aqi_records(mixed_records, station_lookup, quarantine_list=q_rows)
    assert len(valid_rows) == 2
    assert valid_rows[1]["pm25"] is None
    assert len(q_rows) == 4

    q_file = test2.write_quarantine_records(q_rows, quarantine_dir=tmp_path / "_quarantine")
    assert q_file is not None and q_file.exists()
    assert len(q_file.read_text(encoding="utf-8").strip().splitlines()) == 4

    # Open-Meteo VariablesLength guard
    class _FakeHourly:
        def Time(self): return 1704067200
        def TimeEnd(self): return 1704070800
        def Interval(self): return 3600
        def VariablesLength(self): return 3  # mismatch vs 8 HOURLY_VARS

    class _FakeResp:
        def Hourly(self): return _FakeHourly()
        def UtcOffsetSeconds(self): return 25200

    with pytest.raises(ValueError, match="schema mismatch"):
        omw.response_to_df(_FakeResp(), {"station_code": "HN"})


def test_era5_h5py_chunked_low_ram_provenance_and_area_validation(tmp_path: Path):
    """#9/#10/#11: h5py chunk-aligned read on real 1.23 GB NetCDF stays low RAM, writes provenance, checks AREA."""
    stations, t_min, t_max = era5.load_tedp_info(era5.TEDP_CSV)
    # #10: default AREA must pass, tight AREA must raise ValueError
    era5.validate_area_covers_stations(era5.DEFAULT_AREA, stations, min_margin_deg=0.5)
    with pytest.raises(ValueError, match="không đủ biên đệm"):
        era5.validate_area_covers_stations([21.4, 105.5, 10.2, 109.5], stations, min_margin_deg=0.5)

    real_nc = era5.CDS_CACHE_DIR / "era5_3d_merged_all.nc"
    if not real_nc.exists():
        pytest.skip("era5_3d_merged_all.nc not found on disk")

    assert era5.is_hdf5_file(real_nc)
    gc.collect()
    proc = psutil.Process()
    rss_before_mb = proc.memory_info().rss / (1024 * 1024)

    # Extract 1 month slice (744h) directly from the real 1.23 GB file via h5py chunked reader
    df_chunked, prov = era5.extract_hdf5_era5_chunked(
        real_nc,
        stations,
        pd.Timestamp("2024-01-01 00:00:00"),
        pd.Timestamp("2024-01-31 23:00:00"),
        keep_vars=era5.EXPECTED_SHORT_VARS,
    )
    rss_after_mb = proc.memory_info().rss / (1024 * 1024)
    rss_delta_mb = rss_after_mb - rss_before_mb

    assert not df_chunked.empty
    assert df_chunked["station_code"].nunique() == 11
    assert prov["reader"] == "h5py_chunk_aligned"
    assert len(prov["sha256"]) == 64
    assert prov["dataset_version"] == "era5_unknown_no_expver"
    # Must NOT load the full 1,226 MB file into RAM bytes
    assert rss_delta_mb < 350.0, f"RSS delta too high: {rss_delta_mb:.1f} MB"
