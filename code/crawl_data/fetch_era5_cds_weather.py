"""
fetch_era5_cds_weather.py
=========================
Tải dữ liệu thời tiết lịch sử ERA5 từ Copernicus Climate Data Store (CDS)
`reanalysis-era5-single-levels` theo từng tháng (resumable) cho giai đoạn
đồng bộ 01/2024–06/2026 (`2024-01-01 00:00:00` -> `2026-06-30 23:00:00`,
UTC+7 Asia/Bangkok), trích xuất và chuyển đổi 8 biến chuẩn WEATHER_COLS
tại trọng tâm 11 tỉnh vào `data_test/weather_openmeteo_province_4y.csv`.

Khung UTC tương ứng:
    2023-12-31 17:00:00 UTC -> 2026-06-30 16:00:00 UTC
    (31 file tháng: era5_2023-12.nc .. era5_2026-06.nc + era5_geopotential.nc)

Chạy:
    python -X utf8 code/crawl_data/fetch_era5_cds_weather.py
    python -X utf8 code/crawl_data/fetch_era5_cds_weather.py --start-month 2024-01 --end-month 2024-06 --download-only
    python -X utf8 code/crawl_data/fetch_era5_cds_weather.py --extract-only
"""

from __future__ import annotations

import argparse
import calendar
import hashlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import time
import zipfile
from datetime import datetime
from pathlib import Path

try:
    import h5py
except ImportError:
    h5py = None

# Fix encoding cho terminal Windows (cp1258 khong ho tro unicode tieng Viet)
if hasattr(sys.stdout, "buffer") and getattr(sys.stdout, "encoding", "").lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

try:
    import cdsapi
except ImportError:
    cdsapi = None
try:
    import netCDF4
except ImportError:
    netCDF4 = None
import numpy as np
import pandas as pd
try:
    import xarray as xr
except ImportError:
    xr = None

# ============================================================
# CẤU HÌNH CDS API, ĐƯỜNG DẪN & SCHEMA CHUẨN
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent.parent
DATA_TEST_DIR = BASE_DIR / "data_test"
DATA_TEST_DIR.mkdir(parents=True, exist_ok=True)
BRONZE_DIR = BASE_DIR / "lakehouse_storage" / "bronze"
CDS_CACHE_DIR = BRONZE_DIR / "era5_cds_blh"
CDS_CACHE_DIR.mkdir(parents=True, exist_ok=True)

TAG = os.getenv("SYNC_TAG", "4y")
TEDP_CSV = DATA_TEST_DIR / f"cleaned_tedp_province_{TAG}.csv"
OUTPUT_CSV = DATA_TEST_DIR / f"weather_openmeteo_province_{TAG}.csv"
GEOPOTENTIAL_NC = CDS_CACHE_DIR / "era5_geopotential.nc"
PROVENANCE_FILE = BRONZE_DIR / "_weather_provenance.json"

CDS_URL = os.getenv("CDSAPI_URL", "https://cds.climate.copernicus.eu/api")
CDS_KEY = os.getenv("CDSAPI_KEY", "").strip()
CDS_DATASET = "reanalysis-era5-single-levels"

UTC_OFFSET_HOURS = 7  # Asia/Bangkok (UTC+7)
DEFAULT_AREA = [22.0, 105.25, 10.0, 109.75]  # [North, West, South, East] bao trùm 11 tâm tỉnh + 0.5°


def parse_area_str(area_str: str | None) -> list[float]:
    """Parse chuỗi 'N,W,S,E' thành danh sách 4 float [North, West, South, East]."""
    if not area_str:
        return list(DEFAULT_AREA)
    parts = [float(x.strip()) for x in area_str.split(",") if x.strip()]
    if len(parts) != 4:
        raise ValueError(f"ERA5_AREA / --area phải có đúng 4 giá trị N,W,S,E (nhận: {area_str!r})")
    north, west, south, east = parts
    if north <= south or east <= west:
        raise ValueError(f"Bounding box không hợp lệ (cần N>S và E>W): {parts}")
    return [north, west, south, east]


AREA = parse_area_str(os.getenv("ERA5_AREA"))


def validate_area_covers_stations(
    area: list[float],
    stations: pd.DataFrame,
    min_margin_deg: float = 0.5,
) -> None:
    """Kiểm tra toàn bộ tọa độ trạm/tỉnh nằm gọn trong AREA kèm biên đệm >= min_margin_deg."""
    north, west, south, east = [float(x) for x in area]
    max_lat = float(stations["latitude"].max())
    min_lat = float(stations["latitude"].min())
    max_lon = float(stations["longitude"].max())
    min_lon = float(stations["longitude"].min())
    eps = 1e-6
    violations = []
    if north < max_lat + min_margin_deg - eps:
        violations.append(f"North={north} < max_lat({max_lat:.4f})+{min_margin_deg}")
    if south > min_lat - min_margin_deg + eps:
        violations.append(f"South={south} > min_lat({min_lat:.4f})-{min_margin_deg}")
    if west > min_lon - min_margin_deg + eps:
        violations.append(f"West={west} > min_lon({min_lon:.4f})-{min_margin_deg}")
    if east < max_lon + min_margin_deg - eps:
        violations.append(f"East={east} < max_lon({max_lon:.4f})+{min_margin_deg}")
    if violations:
        raise ValueError(
            f"Bounding box AREA={area} không đủ biên đệm {min_margin_deg}° cho các tỉnh: {'; '.join(violations)}"
        )

ERA5_VARIABLES = [
    "2m_temperature",
    "2m_dewpoint_temperature",
    "surface_pressure",
    "total_precipitation",
    "10m_u_component_of_wind",
    "10m_v_component_of_wind",
    "boundary_layer_height",
]
EXPECTED_SHORT_VARS = {"t2m", "d2m", "sp", "tp", "u10", "v10", "blh"}

STATION_COLS = [
    "station_id",
    "station_code",
    "station_name",
    "province_name",
    "latitude",
    "longitude",
]

WEATHER_COLS = [
    "temperature_2m",
    "relative_humidity_2m",
    "dew_point_2m",
    "surface_pressure",
    "precipitation",
    "wind_speed_10m",
    "wind_direction_10m",
    "boundary_layer_height",
]

# Đúng thứ tự 19 cột của SILVER_WEATHER_PROVINCE_SCHEMA
OUTPUT_COLS = [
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
    *WEATHER_COLS,
    "weather_source",
]

STATIC_ELEVATION_FALLBACK = {
    "Bắc Ninh": 6.0,
    "Đà Nẵng": 4.0,
    "Gia Lai": 0.0,
    "Hải Phòng": 8.0,
    "Hà Nội": 13.0,
    "HCM": 3.0,
    "Hưng Yên": 2.0,
    "Lâm Đồng": 1484.0,
    "Ninh Bình": 6.0,
    "Quảng Ngãi": 10.0,
    "Tây Ninh": 5.0,
}

DEFAULT_START_MONTH = "2023-12"
DEFAULT_END_MONTH = "2026-06"
FIXED_START_LOCAL = pd.Timestamp(os.getenv("WEATHER_START_DATETIME", "2024-01-01 00:00:00"))
FIXED_END_LOCAL = pd.Timestamp(os.getenv("WEATHER_END_DATETIME", "2026-06-30 23:00:00"))
MAX_RETRIES = 5


# ============================================================
# 1. TIỆN ÍCH NETCDF / HDF5 CHUNK-ALIGNED & STREAM COPY AN TOÀN UNICODE
# ============================================================

HDF5_MAGIC = b"\x89HDF\r\n\x1a\n"
STREAM_COPY_CHUNK = 8 * 1024 * 1024  # 8 MB


def is_hdf5_file(nc_path: Path) -> bool:
    """Kiểm tra file có phải định dạng HDF5/NetCDF4 không."""
    try:
        with open(nc_path, "rb") as f:
            return f.read(8) == HDF5_MAGIC
    except OSError:
        return False


def compute_file_sha256(file_path: Path, chunk_size: int = 1024 * 1024) -> str:
    """Tính SHA-256 theo luồng (không nạp file vào RAM)."""
    h = hashlib.sha256()
    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _stream_copy_file(src: Path, dst: Path, chunk_size: int = STREAM_COPY_CHUNK) -> None:
    """Copy file theo luồng 8 MB (tránh nạp toàn bộ file vào RAM bằng read_bytes)."""
    with open(src, "rb") as fsrc, open(dst, "wb") as fdst:
        shutil.copyfileobj(fsrc, fdst, length=chunk_size)


def open_nc_unicode_safe(nc_path: Path, keep_vars: set[str] | None = None) -> xr.Dataset:
    """
    Mở file NetCDF an toàn với đường dẫn tiếng Việt trên Windows mà KHÔNG dùng `Path.read_bytes()`
    (tránh nhân đôi RAM cho file lớn): stream-copy 8 MB sang thư mục tạm ASCII rồi đọc `xr.open_dataset`.
    Với file HDF5 lớn (như `era5_3d_merged_all.nc`), luồng trích xuất chính ưu tiên `extract_hdf5_era5_chunked`
    (đọc thẳng bằng `h5py` không cần copy 1 byte nào).
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_nc = Path(tmpdir) / "input.nc"
        _stream_copy_file(Path(nc_path), tmp_nc)
        with xr.open_dataset(tmp_nc) as ds:
            if keep_vars is not None:
                drop_vars = [v for v in ds.data_vars if v not in keep_vars]
                if drop_vars:
                    ds = ds.drop_vars(drop_vars)
            loaded = ds.load()
        return loaded


def _decode_cf_time_array(vals: np.ndarray, units_raw: str | bytes | None) -> pd.DatetimeIndex:
    """Giải mã trục thời gian CF-convention của NetCDF/HDF5 thành pd.DatetimeIndex (UTC naive)."""
    if isinstance(units_raw, bytes):
        units = units_raw.decode("utf-8", errors="ignore").strip()
    else:
        units = str(units_raw or "seconds since 1970-01-01 00:00:00").strip()

    m = re.match(r"^(seconds|minutes|hours|days)\s+since\s+(.+)$", units, flags=re.IGNORECASE)
    if not m:
        return pd.to_datetime(vals, unit="s")
    unit_word = m.group(1).lower()
    origin_str = m.group(2).strip()
    unit_map = {"seconds": "s", "minutes": "m", "hours": "h", "days": "D"}
    origin = pd.to_datetime(origin_str, utc=True).tz_localize(None)
    return origin + pd.to_timedelta(vals.astype(np.float64), unit=unit_map[unit_word])


def _bilinear_weights_1d(axis: np.ndarray, coord: float) -> tuple[int, int, float, int]:
    """Tính cặp chỉ số (i0, i1), trọng số tuyến tính w và chỉ số gần nhất (i_near) trên trục tăng dần."""
    n = len(axis)
    if n == 1:
        return 0, 0, 0.0, 0
    i_near = int(np.argmin(np.abs(axis - coord)))
    if coord <= axis[0]:
        return 0, 0, 0.0, 0
    if coord >= axis[-1]:
        return n - 1, n - 1, 0.0, n - 1
    i1 = int(np.searchsorted(axis, coord, side="right"))
    i0 = max(0, i1 - 1)
    i1 = min(n - 1, i1)
    denom = float(axis[i1] - axis[i0])
    w = (coord - float(axis[i0])) / denom if denom > 0 else 0.0
    return i0, i1, w, i_near


def _extract_unique_expver(raw_ev) -> list[str]:
    """Chuẩn hóa & khử trùng lặp expver (hỗ trợ cả 1D string/bytes và 2D char array)."""
    arr = np.asarray(raw_ev)
    if arr.ndim == 2 and arr.dtype.kind in ("S", "U"):
        vals = [
            b"".join(row).decode("utf-8", errors="ignore").strip()
            if arr.dtype.kind == "S"
            else "".join(row).strip()
            for row in arr
        ]
    else:
        vals = [
            v.decode("utf-8", errors="ignore").strip() if isinstance(v, (bytes, np.bytes_)) else str(v).strip()
            for v in np.atleast_1d(arr).ravel()
        ]
    return sorted({v for v in vals if v})


def _classify_expver(expver_vals: list[str]) -> str:
    """Ánh xạ mã expver của CDS ERA5 sang nhãn dataset_version dễ kiểm toán."""
    if not expver_vals:
        return "era5_unknown_no_expver"
    norm = sorted({str(v).strip().zfill(4) for v in expver_vals})
    if norm == ["0001"]:
        return "era5_final_0001"
    if norm == ["0005"]:
        return "era5t_prelim_0005"
    return "era5_mixed_" + "_".join(norm)


def extract_hdf5_era5_chunked(
    nc_path: Path,
    stations: pd.DataFrame,
    t_min: pd.Timestamp,
    t_max: pd.Timestamp,
    keep_vars: set[str] = EXPECTED_SHORT_VARS,
) -> tuple[pd.DataFrame, dict]:
    """
    Đọc trực tiếp file NetCDF4/HDF5 bằng `h5py` ngay trên đường dẫn tiếng Việt (0 byte copy),
    đọc từng biến theo đúng HDF5 chunk thời gian (`chunks[0]`, ~59 MB/block) rồi nội suy song tuyến
    vector hóa về 11 trọng tâm tỉnh -> Peak RSS < 250 MB cho file 1,23 GB.
    """
    if h5py is None:
        raise ImportError("Cần thư viện h5py để dùng chế độ đọc HDF5 chunk-aligned.")

    with h5py.File(str(nc_path), "r") as hf:
        time_key = "valid_time" if "valid_time" in hf else "time"
        time_ds = hf[time_key]
        utc_index = _decode_cf_time_array(time_ds[:], time_ds.attrs.get("units"))
        local_index = utc_index + pd.Timedelta(hours=UTC_OFFSET_HOURS)

        time_mask = (local_index >= t_min) & (local_index <= t_max)
        valid_t_idx = np.where(time_mask)[0]

        expver_vals: list[str] = []
        if "expver" in hf:
            expver_vals = _extract_unique_expver(hf["expver"][:])
        dataset_version = _classify_expver(expver_vals)

        present_vars = sorted(v for v in keep_vars if v in hf)
        prov_info = {
            "file_name": nc_path.name,
            "size_bytes": int(nc_path.stat().st_size),
            "sha256": compute_file_sha256(nc_path),
            "reader": "h5py_chunk_aligned",
            "dataset_version": dataset_version,
            "expver_values": expver_vals,
            "present_vars": present_vars,
            "matched_hours": int(len(valid_t_idx)),
        }
        if not present_vars or len(valid_t_idx) == 0:
            return pd.DataFrame(), prov_info

        lats_raw = np.asarray(hf["latitude"][:], dtype=np.float64)
        lons_raw = np.asarray(hf["longitude"][:], dtype=np.float64)
        lat_flip = len(lats_raw) > 1 and lats_raw[0] > lats_raw[-1]
        lon_flip = len(lons_raw) > 1 and lons_raw[0] > lons_raw[-1]
        lats = lats_raw[::-1] if lat_flip else lats_raw
        lons = lons_raw[::-1] if lon_flip else lons_raw

        # Tiền tính toán chỉ số gốc (trong hệ tọa độ nguyên bản của file để tránh copy đảo mảng 3D!)
        n_lat = len(lats)
        n_lon = len(lons)
        st_specs = []
        for _, row in stations.iterrows():
            lat = float(row["latitude"])
            lon = float(row["longitude"])
            i0, i1, wy, i_near = _bilinear_weights_1d(lats, lat)
            j0, j1, wx, j_near = _bilinear_weights_1d(lons, lon)
            st_specs.append({
                "station_code": str(row["station_code"]),
                "grid_latitude": float(lats[i_near]),
                "grid_longitude": float(lons[j_near]),
                "i0": (n_lat - 1 - i0) if lat_flip else i0,
                "i1": (n_lat - 1 - i1) if lat_flip else i1,
                "wy": wy,
                "i_near": (n_lat - 1 - i_near) if lat_flip else i_near,
                "j0": (n_lon - 1 - j0) if lon_flip else j0,
                "j1": (n_lon - 1 - j1) if lon_flip else j1,
                "wx": wx,
                "j_near": (n_lon - 1 - j_near) if lon_flip else j_near,
            })

        n_t_valid = len(valid_t_idx)
        local_sub = local_index[valid_t_idx]
        per_station_arrays: dict[str, dict[str, np.ndarray]] = {
            sp["station_code"]: {v: np.empty(n_t_valid, dtype=np.float64) for v in present_vars}
            for sp in st_specs
        }

        t_start_i = int(valid_t_idx[0])
        t_end_i = int(valid_t_idx[-1]) + 1

        def _corner_vec(raw_blk, rel_idx, lat_i: int, lon_i: int, has_ev: bool, fill_v, sf: float, ao: float) -> np.ndarray:
            if has_ev:
                sl = raw_blk[rel_idx, :, lat_i, lon_i].astype(np.float64)
                if fill_v is not None and not np.isnan(fill_v):
                    sl[raw_blk[rel_idx, :, lat_i, lon_i] == fill_v] = np.nan
                vec = sl[:, 0]
                for ev_i in range(1, sl.shape[1]):
                    vec = np.where(np.isnan(vec), sl[:, ev_i], vec)
            else:
                raw_1d = raw_blk[rel_idx, lat_i, lon_i]
                vec = raw_1d.astype(np.float64)
                if fill_v is not None and not np.isnan(fill_v):
                    vec[raw_1d == fill_v] = np.nan
            if sf != 1.0 or ao != 0.0:
                vec = vec * sf + ao
            return vec

        for var in present_vars:
            dset = hf[var]
            chunks = dset.chunks
            chunk_t = int(chunks[0]) if (chunks and chunks[0] > 0) else 4096
            scale_factor = float(dset.attrs.get("scale_factor", 1.0))
            add_offset = float(dset.attrs.get("add_offset", 0.0))
            fill_val = dset.attrs.get("_FillValue", None)
            has_expver_dim = dset.ndim == 4

            out_pos = 0
            # Duyệt theo đúng ranh giới chunk HDF5, giữ raw_blk ở float32 (~59 MB) và chỉ ép float64 trên vector 1D!
            first_block = (t_start_i // chunk_t) * chunk_t
            for blk_s in range(first_block, t_end_i, chunk_t):
                blk_e = min(blk_s + chunk_t, int(dset.shape[0]))
                in_blk = valid_t_idx[(valid_t_idx >= blk_s) & (valid_t_idx < blk_e)]
                if len(in_blk) == 0:
                    continue

                rel_idx = in_blk - blk_s
                raw_blk = dset[blk_s:blk_e]
                n_take = len(rel_idx)
                for sp in st_specs:
                    i0, i1, wy = sp["i0"], sp["i1"], sp["wy"]
                    j0, j1, wx = sp["j0"], sp["j1"], sp["wx"]
                    v00 = _corner_vec(raw_blk, rel_idx, i0, j0, has_expver_dim, fill_val, scale_factor, add_offset)
                    v01 = _corner_vec(raw_blk, rel_idx, i0, j1, has_expver_dim, fill_val, scale_factor, add_offset)
                    v10 = _corner_vec(raw_blk, rel_idx, i1, j0, has_expver_dim, fill_val, scale_factor, add_offset)
                    v11 = _corner_vec(raw_blk, rel_idx, i1, j1, has_expver_dim, fill_val, scale_factor, add_offset)
                    interp_v = (
                        (1.0 - wy) * (1.0 - wx) * v00
                        + (1.0 - wy) * wx * v01
                        + wy * (1.0 - wx) * v10
                        + wy * wx * v11
                    )
                    if np.isnan(interp_v).any():
                        near_v = _corner_vec(
                            raw_blk, rel_idx, sp["i_near"], sp["j_near"],
                            has_expver_dim, fill_val, scale_factor, add_offset,
                        )
                        interp_v = np.where(np.isnan(interp_v), near_v, interp_v)
                    per_station_arrays[sp["station_code"]][var][out_pos : out_pos + n_take] = interp_v

                out_pos += n_take
                del raw_blk

        frames = []
        for sp in st_specs:
            code = sp["station_code"]
            d = {
                "station_code": code,
                "datetime": local_sub,
                "grid_latitude": sp["grid_latitude"],
                "grid_longitude": sp["grid_longitude"],
            }
            for var in present_vars:
                d[var] = per_station_arrays[code][var]
            frames.append(pd.DataFrame(d))

        return pd.concat(frames, ignore_index=True), prov_info


def _normalize_dataset(ds: xr.Dataset) -> xr.Dataset:
    """Chuẩn hóa chiều thời gian (`valid_time -> time`), `expver`, chiều đơn và trục toạ độ."""
    if "valid_time" in ds.dims and "time" not in ds.dims:
        ds = ds.rename({"valid_time": "time"})
    elif "valid_time" in ds.coords and "time" not in ds.coords:
        ds = ds.rename({"valid_time": "time"})

    if "expver" in ds.dims:
        ds = ds.bfill("expver").isel(expver=0, drop=True)
    if "expver" in ds.coords:
        ds = ds.reset_coords("expver", drop=True)

    for dim in list(ds.dims):
        if dim not in ("time", "latitude", "longitude") and ds.sizes[dim] == 1:
            ds = ds.isel({dim: 0}, drop=True)

    for coord_name in list(ds.coords):
        if coord_name not in ("time", "latitude", "longitude") and coord_name not in ds.dims:
            ds = ds.reset_coords(coord_name, drop=True)

    if "latitude" in ds.coords and ds.latitude.size > 1:
        if float(ds.latitude.values[0]) > float(ds.latitude.values[-1]):
            ds = ds.sortby("latitude")
    if "longitude" in ds.coords and ds.longitude.size > 1:
        if float(ds.longitude.values[0]) > float(ds.longitude.values[-1]):
            ds = ds.sortby("longitude")

    return ds


def unpack_and_merge_cds_download(raw_path: Path, target_nc: Path) -> None:
    """
    Xử lý phản hồi từ CDS (ZIP chứa nhiều `.nc` như `stepType-instant.nc` +
    `stepType-accum.nc`, hoặc file `.nc` đơn lẻ), chuẩn hóa và ghi nguyên tử
    ra `target_nc` thông qua thư mục tạm ASCII (`tempfile.TemporaryDirectory`).
    """
    with open(raw_path, "rb") as f:
        magic = f.read(4)

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_dir_path = Path(tmpdir)
        datasets = []

        if magic == b"PK\x03\x04":
            with zipfile.ZipFile(raw_path, "r") as zf:
                nc_names = sorted(n for n in zf.namelist() if n.endswith(".nc"))
                if not nc_names:
                    raise RuntimeError(f"ZIP từ CDS không chứa file .nc: {zf.namelist()}")
                for name in nc_names:
                    extracted = Path(zf.extract(name, path=tmp_dir_path))
                    ds_part = open_nc_unicode_safe(extracted)
                    datasets.append(_normalize_dataset(ds_part))
        else:
            ds_single = open_nc_unicode_safe(raw_path)
            datasets.append(_normalize_dataset(ds_single))

        if len(datasets) == 1:
            merged = datasets[0]
        else:
            merged = xr.merge(datasets, compat="override", join="exact")

        tmp_out_nc = tmp_dir_path / "merged.nc"
        merged.to_netcdf(tmp_out_nc)
        part_path = target_nc.with_suffix(".nc.part")
        _stream_copy_file(tmp_out_nc, part_path)

    part_path.replace(target_nc)


# ============================================================
# 2. LỊCH THÁNG & KIỂM TRA TOÀN VẸN FILE BRONZE
# ============================================================

def iter_month_specs(
    start_month: str = DEFAULT_START_MONTH,
    end_month: str = DEFAULT_END_MONTH,
    area: list[float] | None = None,
):
    """
    Sinh đặc tả tải cho từng tháng từ `start_month` đến `end_month` (`YYYY-MM`).
    Tháng `2023-12` chỉ tải ngày 31, các giờ `17:00..23:00 UTC` (7 giờ) tương ứng
    `2024-01-01 00:00..06:00` UTC+7.
    """
    active_area = list(area) if area is not None else list(AREA)
    sy, sm = map(int, start_month.split("-"))
    ey, em = map(int, end_month.split("-"))

    cur_y, cur_m = sy, sm
    while (cur_y, cur_m) <= (ey, em):
        tag = f"{cur_y:04d}-{cur_m:02d}"
        if tag == "2023-12":
            days = ["31"]
            times = [f"{h:02d}:00" for h in range(17, 24)]
            expected_hours = 7
        else:
            n_days = calendar.monthrange(cur_y, cur_m)[1]
            days = [f"{d:02d}" for d in range(1, n_days + 1)]
            times = [f"{h:02d}:00" for h in range(24)]
            expected_hours = n_days * 24

        request = {
            "product_type": ["reanalysis"],
            "variable": ERA5_VARIABLES,
            "year": [f"{cur_y:04d}"],
            "month": [f"{cur_m:02d}"],
            "day": days,
            "time": times,
            "data_format": "netcdf",
            "download_format": "unarchived",
            "area": active_area,
        }
        yield {
            "tag": tag,
            "nc_path": CDS_CACHE_DIR / f"era5_{tag}.nc",
            "expected_hours": expected_hours,
            "request": request,
        }

        if cur_m == 12:
            cur_y += 1
            cur_m = 1
        else:
            cur_m += 1


def validate_monthly_nc(nc_path: Path, expected_hours: int) -> tuple[bool, str]:
    """Kiểm tra file NetCDF tháng tồn tại, đủ 7 biến, đủ số giờ UTC và 0 NaN."""
    if not nc_path.exists() or nc_path.stat().st_size <= 1000:
        return False, "file thiếu hoặc kích thước quá nhỏ"
    try:
        ds = _normalize_dataset(open_nc_unicode_safe(nc_path))
    except Exception as exc:  # noqa: BLE001
        return False, f"lỗi đọc NetCDF: {exc}"

    missing_vars = EXPECTED_SHORT_VARS - set(ds.data_vars)
    if missing_vars:
        return False, f"thiếu biến {sorted(missing_vars)}"

    n_time = int(ds.sizes.get("time", -1))
    if n_time != expected_hours:
        return False, f"số giờ UTC={n_time} != kỳ vọng {expected_hours}"

    for var in sorted(EXPECTED_SHORT_VARS):
        vals = ds[var].values
        if np.isnan(vals).any():
            n_nan = int(np.isnan(vals).sum())
            return False, f"biến {var} có {n_nan} NaN"

    return True, "ok"


def validate_geopotential_nc(nc_path: Path) -> tuple[bool, str]:
    """Kiểm tra file `era5_geopotential.nc` có biến `z` hợp lệ, 0 NaN."""
    if not nc_path.exists() or nc_path.stat().st_size <= 500:
        return False, "file thiếu hoặc kích thước quá nhỏ"
    try:
        ds = _normalize_dataset(open_nc_unicode_safe(nc_path))
    except Exception as exc:  # noqa: BLE001
        return False, f"lỗi đọc NetCDF: {exc}"

    if "z" not in ds.data_vars:
        return False, f"thiếu biến 'z' (có {list(ds.data_vars)})"
    if np.isnan(ds["z"].values).any():
        return False, "biến 'z' chứa NaN"
    return True, "ok"


def download_cds_item(client: cdsapi.Client, request: dict, target_nc: Path, validate_fn, label: str) -> Path:
    """Tải 1 request CDS vào thư mục tạm ASCII, giải nén/gộp, kiểm tra và ghi nguyên tử."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            print(f"[CDS] Tải {label} (lần {attempt}/{MAX_RETRIES})...")
            with tempfile.TemporaryDirectory() as tmpdir:
                raw_dl = Path(tmpdir) / "cds_raw.download"
                client.retrieve(CDS_DATASET, request, str(raw_dl))
                unpack_and_merge_cds_download(raw_dl, target_nc)

            ok, reason = validate_fn(target_nc)
            if not ok:
                target_nc.unlink(missing_ok=True)
                raise RuntimeError(f"Validation thất bại cho {target_nc.name}: {reason}")

            print(f"  [OK] {target_nc.name} ({target_nc.stat().st_size:,} bytes)")
            return target_nc
        except Exception as exc:  # noqa: BLE001
            print(f"  [WARN] {label} lỗi lần {attempt}/{MAX_RETRIES}: {exc}")
            target_nc.with_suffix(".nc.part").unlink(missing_ok=True)
            if attempt == MAX_RETRIES:
                raise
            wait_s = min(60, 10 * attempt)
            print(f"  -> Chờ {wait_s}s trước khi thử lại...")
            time.sleep(wait_s)

    return target_nc


def download_all_bronze(
    start_month: str = DEFAULT_START_MONTH,
    end_month: str = DEFAULT_END_MONTH,
    skip_geopotential: bool = False,
    area: list[float] | None = None,
) -> list[Path]:
    """Tải tuần tự & có resume toàn bộ các tháng ERA5 còn thiếu + `era5_geopotential.nc`."""
    active_area = list(area) if area is not None else list(AREA)
    if TEDP_CSV.exists():
        stations, _, _ = load_tedp_info(TEDP_CSV)
        validate_area_covers_stations(active_area, stations, min_margin_deg=0.5)
    specs = list(iter_month_specs(start_month, end_month, area=active_area))
    pending_specs = []
    ready_paths = []

    for spec in specs:
        ok, reason = validate_monthly_nc(spec["nc_path"], spec["expected_hours"])
        if ok:
            print(f"[SKIP] {spec['nc_path'].name} hợp lệ ({spec['expected_hours']}h UTC)")
            ready_paths.append(spec["nc_path"])
        else:
            print(f"[NEED] {spec['nc_path'].name}: {reason}")
            pending_specs.append(spec)

    need_geo = False
    if not skip_geopotential:
        geo_ok, geo_reason = validate_geopotential_nc(GEOPOTENTIAL_NC)
        if geo_ok:
            print(f"[SKIP] {GEOPOTENTIAL_NC.name} hợp lệ")
        else:
            print(f"[NEED] {GEOPOTENTIAL_NC.name}: {geo_reason}")
            need_geo = True

    if pending_specs or need_geo:
        cdsapirc_exists = (Path.home() / ".cdsapirc").is_file()
        if not CDS_KEY and not cdsapirc_exists:
            raise RuntimeError(
                "Thiếu thông tin xác thực Copernicus CDS API. "
                "Hãy thiết lập biến môi trường `CDSAPI_KEY` (hoặc tạo `~/.cdsapirc`) trước khi tải dữ liệu."
            )
        print(f"\nKết nối Copernicus CDS API: {CDS_URL}")
        client = cdsapi.Client(url=CDS_URL, key=CDS_KEY) if CDS_KEY else cdsapi.Client()

        if need_geo:
            geo_req = {
                "product_type": ["reanalysis"],
                "variable": ["geopotential"],
                "year": ["2024"],
                "month": ["01"],
                "day": ["01"],
                "time": ["00:00"],
                "data_format": "netcdf",
                "download_format": "unarchived",
                "area": active_area,
            }
            download_cds_item(client, geo_req, GEOPOTENTIAL_NC, validate_geopotential_nc, "era5_geopotential")

        for idx, spec in enumerate(pending_specs, start=1):
            print(f"\n--- Tiến độ tải tháng: {idx}/{len(pending_specs)} ({spec['tag']}) ---")
            download_cds_item(
                client,
                spec["request"],
                spec["nc_path"],
                lambda p, eh=spec["expected_hours"]: validate_monthly_nc(p, eh),
                spec["tag"],
            )
            ready_paths.append(spec["nc_path"])

    return sorted(ready_paths)


# ============================================================
# 3. ĐỌC TEDP & TRÍCH XUẤT / CHUYỂN ĐỔI 8 BIẾN CHUẨN ERA5
# ============================================================

def load_tedp_info(csv_path: Path):
    """Đọc danh sách 11 trạm/tỉnh và khung thời gian `[t_min, t_max]` từ TEDP province CSV."""
    if not Path(csv_path).exists():
        raise FileNotFoundError(f"Không tìm thấy {csv_path} -> chạy sync_tedp_province.py trước")

    df = pd.read_csv(
        csv_path,
        usecols=STATION_COLS + ["datetime"],
        dtype={"station_id": str, "station_code": str},
        parse_dates=["datetime"],
    )
    t_min = max(df["datetime"].min(), FIXED_START_LOCAL)
    t_max = min(df["datetime"].max(), FIXED_END_LOCAL)
    stations = (
        df[STATION_COLS]
        .drop_duplicates("station_code")
        .sort_values("station_code")
        .reset_index(drop=True)
    )
    return stations, t_min, t_max


def compute_station_elevations(stations: pd.DataFrame) -> dict[str, float]:
    """Tính cao độ (m) tại tâm 11 tỉnh từ `era5_geopotential.nc` (`z / 9.80665`), fallback tĩnh nếu thiếu."""
    elevations: dict[str, float] = {}
    geo_ok, _ = validate_geopotential_nc(GEOPOTENTIAL_NC)
    if geo_ok:
        ds_geo = _normalize_dataset(open_nc_unicode_safe(GEOPOTENTIAL_NC))
        da_z = ds_geo["z"]
        if "time" in da_z.dims:
            da_z = da_z.isel(time=0, drop=True)
        for _, row in stations.iterrows():
            lat = float(row["latitude"])
            lon = float(row["longitude"])
            val = float(da_z.interp(latitude=lat, longitude=lon, method="linear").values)
            if np.isnan(val):
                val = float(da_z.sel(latitude=lat, longitude=lon, method="nearest").values)
            elevations[row["station_code"]] = round(val / 9.80665, 2)
        return elevations

    for _, row in stations.iterrows():
        pname = row["province_name"]
        elevations[row["station_code"]] = float(STATIC_ELEVATION_FALLBACK.get(pname, 0.0))
    return elevations


def _interp_var_at_point(da: xr.DataArray, lat: float, lon: float) -> np.ndarray:
    """Nội suy song tuyến (`linear`) trong `float64` với fallback `nearest` cho ô NaN."""
    vals = da.interp(latitude=lat, longitude=lon, method="linear").values.astype(np.float64)
    if np.isnan(vals).any():
        nearest_vals = da.sel(latitude=lat, longitude=lon, method="nearest").values.astype(np.float64)
        vals = np.where(np.isnan(vals), nearest_vals, vals)
    return vals


def resolve_input_nc_files(nc_inputs: list[str | Path] | None = None) -> list[Path]:
    """
    Tìm danh sách file `.nc` đầu vào:
    - Nếu truyền `--nc-files` (danh sách file `.nc` hoặc thư mục chứa `.nc`), lấy toàn bộ các file đó.
    - Nếu không truyền, ưu tiên `era5_20[0-9][0-9]-[0-9][0-9].nc` trong `era5_cds_blh/`;
      nếu người dùng tự tải file `.nc` tên bất kỳ đặt trong `era5_cds_blh/`, tự động nhận toàn bộ
      các file `.nc` (trừ `vietnam_blh_2024_land.nc` cũ và `era5_geopotential.nc`).
    """
    excluded = {"vietnam_blh_2024_land.nc", GEOPOTENTIAL_NC.name}
    if nc_inputs:
        resolved: list[Path] = []
        for item in nc_inputs:
            p = Path(item)
            if p.is_dir():
                resolved.extend(sorted(f for f in p.glob("*.nc") if f.name not in excluded))
            elif p.is_file():
                resolved.append(p)
            else:
                raise FileNotFoundError(f"Không tìm thấy đường dẫn NetCDF: {p}")
        if not resolved:
            raise FileNotFoundError(f"Không có file .nc hợp lệ trong: {nc_inputs}")
        return resolved

    monthly = sorted(CDS_CACHE_DIR.glob("era5_20[0-9][0-9]-[0-9][0-9].nc"))
    if monthly:
        return monthly

    any_nc = sorted(f for f in CDS_CACHE_DIR.glob("*.nc") if f.name not in excluded)
    if any_nc:
        return any_nc

    raise FileNotFoundError(
        f"Không tìm thấy file .nc nào trong {CDS_CACHE_DIR} (hãy đặt file .nc đã tải vào đây hoặc truyền --nc-files)"
    )


def extract_era5_to_province_csv(
    nc_inputs: list[str | Path] | None = None,
    area: list[float] | None = None,
    output_csv: Path | None = None,
    provenance_path: Path | None = None,
) -> pd.DataFrame:
    """
    Đọc các file `.nc` đã tải (ưu tiên đường đọc trực tiếp HDF5 chunk-aligned bằng `h5py`
    cho Peak RSS < 250 MB trên file lớn), nội suy song tuyến theo 11 tâm tỉnh,
    chuyển đổi 8 biến WEATHER_COLS, ghi nguyên tử 19 cột chuẩn CSV và xuất sidecar `_weather_provenance.json`.
    """
    out_csv_path = Path(output_csv) if output_csv else OUTPUT_CSV
    prov_json_path = Path(provenance_path) if provenance_path else PROVENANCE_FILE
    active_area = area if area is not None else AREA

    stations, t_min, t_max = load_tedp_info(TEDP_CSV)
    validate_area_covers_stations(active_area, stations, min_margin_deg=0.5)
    n_hours = int((t_max - t_min) / pd.Timedelta(hours=1)) + 1

    print(f"\nTEDP CSV   : {TEDP_CSV}")
    print(f"Khung TG   : {t_min} -> {t_max} ({n_hours:,} giờ x {len(stations)} tỉnh = {n_hours * len(stations):,} dòng)")

    nc_files = resolve_input_nc_files(nc_inputs)
    print(f"NetCDF đọc : {len(nc_files)} files ({nc_files[0].name} .. {nc_files[-1].name})")

    elevations = compute_station_elevations(stations)

    # Đọc bản lưu cũ (nếu có) làm fallback cho biến/giờ chưa có trong file .nc tự tải
    existing_archive: pd.DataFrame | None = None
    if out_csv_path.exists():
        try:
            existing_archive = pd.read_csv(
                out_csv_path,
                dtype={"station_id": str, "station_code": str},
                parse_dates=["datetime"],
            )
            existing_archive = existing_archive[
                (existing_archive["datetime"] >= t_min) & (existing_archive["datetime"] <= t_max)
            ].drop_duplicates(subset=["station_code", "datetime"], keep="last")
        except Exception:  # noqa: BLE001
            existing_archive = None

    raw_frames = []
    source_provenance_files: list[dict] = []
    for nc_path in nc_files:
        if h5py is not None and is_hdf5_file(nc_path):
            df_nc, f_prov = extract_hdf5_era5_chunked(
                nc_path, stations, t_min, t_max, keep_vars=EXPECTED_SHORT_VARS
            )
            source_provenance_files.append(f_prov)
            if not df_nc.empty:
                raw_frames.append(df_nc)
            continue

        ds_raw = open_nc_unicode_safe(nc_path, keep_vars=EXPECTED_SHORT_VARS)
        ev_vals: list[str] = []
        if "expver" in ds_raw.coords or "expver" in ds_raw.dims:
            ev_vals = _extract_unique_expver(ds_raw["expver"].values)
        ds = _normalize_dataset(ds_raw)
        present_vars = [v for v in EXPECTED_SHORT_VARS if v in ds.data_vars]

        utc_index = pd.to_datetime(ds["time"].values) if "time" in ds.coords else pd.DatetimeIndex([])
        local_index = utc_index + pd.Timedelta(hours=UTC_OFFSET_HOURS)
        mask = (local_index >= t_min) & (local_index <= t_max) if len(local_index) > 0 else np.array([], dtype=bool)
        source_provenance_files.append({
            "file_name": nc_path.name,
            "size_bytes": int(nc_path.stat().st_size),
            "sha256": compute_file_sha256(nc_path),
            "reader": "xarray_stream_fallback",
            "dataset_version": _classify_expver(ev_vals),
            "expver_values": ev_vals,
            "present_vars": sorted(present_vars),
            "matched_hours": int(mask.sum()) if len(mask) > 0 else 0,
        })
        if not present_vars or not mask.any():
            continue

        ds_sub = ds.isel(time=mask)
        local_sub = local_index[mask]
        ref_var = present_vars[0]

        for _, row in stations.iterrows():
            lat = float(row["latitude"])
            lon = float(row["longitude"])
            code = row["station_code"]

            nearest_pt = ds_sub[ref_var].sel(latitude=lat, longitude=lon, method="nearest")
            grid_lat = float(nearest_pt.latitude.values)
            grid_lon = float(nearest_pt.longitude.values)

            data_dict = {
                "station_code": code,
                "datetime": local_sub,
                "grid_latitude": grid_lat,
                "grid_longitude": grid_lon,
            }
            for v in present_vars:
                data_dict[v] = _interp_var_at_point(ds_sub[v], lat, lon)
            raw_frames.append(pd.DataFrame(data_dict))

    if not raw_frames:
        raise ValueError("Không trích xuất được mốc thời gian nào khớp với khung TEDP từ các file .nc")

    # Gộp theo (station_code, datetime) để hỗ trợ cả file .nc đầy đủ lẫn file .nc tách biến (instant/accum)
    raw_all = pd.concat(raw_frames, ignore_index=True)
    raw_merged = (
        raw_all.groupby(["station_code", "datetime"], as_index=False)
        .last()
        .sort_values(["station_code", "datetime"])
        .reset_index(drop=True)
    )

    # Tạo lưới chuẩn đầy đủ (11 tỉnh x n_hours) để kiểm tra phần giờ hoặc biến còn thiếu
    full_time = pd.date_range(t_min, t_max, freq="h")
    full_grid = pd.MultiIndex.from_product(
        [stations["station_code"].tolist(), full_time], names=["station_code", "datetime"]
    ).to_frame().reset_index(drop=True)
    raw_merged = full_grid.merge(raw_merged, on=["station_code", "datetime"], how="left")
    raw_merged["grid_latitude"] = raw_merged.groupby("station_code")["grid_latitude"].transform(lambda s: s.ffill().bfill())
    raw_merged["grid_longitude"] = raw_merged.groupby("station_code")["grid_longitude"].transform(lambda s: s.ffill().bfill())

    missing_short = sorted(EXPECTED_SHORT_VARS - set(raw_merged.columns))
    if missing_short and existing_archive is None:
        raise ValueError(f"Các file .nc đã tải còn thiếu biến ngắn ERA5: {missing_short}")

    meta_df = stations.copy()
    meta_df["elevation"] = meta_df["station_code"].map(elevations)
    weather = raw_merged.merge(meta_df, on="station_code", how="left")

    if "t2m" in weather:
        weather["temperature_2m"] = weather["t2m"].to_numpy(dtype=np.float64) - 273.15
    if "d2m" in weather:
        weather["dew_point_2m"] = weather["d2m"].to_numpy(dtype=np.float64) - 273.15
    if {"temperature_2m", "dew_point_2m"} <= set(weather.columns):
        t_c = weather["temperature_2m"].to_numpy(dtype=np.float64)
        td_c = weather["dew_point_2m"].to_numpy(dtype=np.float64)
        weather["relative_humidity_2m"] = np.clip(
            100.0 * np.exp((17.625 * td_c / (243.04 + td_c)) - (17.625 * t_c / (243.04 + t_c))),
            0.0,
            100.0,
        )
    if "sp" in weather:
        weather["surface_pressure"] = weather["sp"].to_numpy(dtype=np.float64) / 100.0
    if "tp" in weather:
        weather["precipitation"] = np.maximum(0.0, weather["tp"].to_numpy(dtype=np.float64) * 1000.0)
    if {"u10", "v10"} <= set(weather.columns):
        u10 = weather["u10"].to_numpy(dtype=np.float64)
        v10 = weather["v10"].to_numpy(dtype=np.float64)
        ws = np.hypot(u10, v10)
        wd_raw = np.degrees(np.arctan2(-u10, -v10)) % 360.0
        weather["wind_speed_10m"] = ws
        weather["wind_direction_10m"] = np.where((ws == 0.0) | (wd_raw >= 360.0), 0.0, wd_raw)
    if "blh" in weather:
        weather["boundary_layer_height"] = weather["blh"].to_numpy(dtype=np.float64)

    # Nếu file .nc tự tải thiếu sp/tp hoặc thiếu các ngày cuối tháng 06/2026, tự động bù từ bản archive sẵn có
    filled_from_archive_mask = np.zeros(len(weather), dtype=bool)
    if existing_archive is not None:
        arch_sub = existing_archive[["station_code", "datetime", *WEATHER_COLS]].rename(
            columns={c: f"_arch_{c}" for c in WEATHER_COLS}
        )
        weather = weather.merge(arch_sub, on=["station_code", "datetime"], how="left")
        filled_info = []
        for c in WEATHER_COLS:
            if c not in weather.columns:
                weather[c] = weather[f"_arch_{c}"]
                filled_from_archive_mask |= weather[f"_arch_{c}"].notna().to_numpy()
                filled_info.append(f"{c} (100% từ archive)")
            else:
                na_mask = weather[c].isna().to_numpy()
                n_na = int(na_mask.sum())
                if n_na > 0:
                    weather[c] = weather[c].fillna(weather[f"_arch_{c}"])
                    filled_from_archive_mask |= na_mask & weather[f"_arch_{c}"].notna().to_numpy()
                    filled_info.append(f"{c} ({n_na:,} dòng cuối từ archive)")
            weather = weather.drop(columns=[f"_arch_{c}"])
        if filled_info:
            print(f"[INFO] Đã tự động bù phần biến/giờ chưa có trong .nc: {', '.join(filled_info)}")

    weather["weather_source"] = np.where(filled_from_archive_mask, "era5_cds+archive_fill", "era5_cds")

    weather = weather.sort_values(["station_code", "datetime"]).reset_index(drop=True)
    weather = weather[OUTPUT_COLS]

    # Kiểm tra toàn vẹn nghiêm ngặt trước khi lưu
    expected_rows = len(stations) * n_hours
    if len(weather) != expected_rows:
        raise ValueError(f"Số dòng={len(weather):,} != kỳ vọng {expected_rows:,}")

    counts = weather.groupby("station_code")["datetime"].nunique()
    if not (counts == n_hours).all():
        raise ValueError(f"Thiếu giờ ở tỉnh:\n{counts[counts != n_hours]}")

    if weather.isna().any().any():
        raise ValueError(f"Phát hiện NaN trong dữ liệu ERA5:\n{weather.isna().sum()}")

    allowed_sources = {"era5_cds", "era5_cds+archive_fill"}
    if not set(weather["weather_source"].unique()).issubset(allowed_sources):
        raise ValueError(f"Giá trị weather_source không hợp lệ: {weather['weather_source'].unique()}")

    out_save = weather.copy()
    out_save["datetime"] = out_save["datetime"].dt.strftime("%Y-%m-%d %H:%M:%S")
    tmp_csv = out_csv_path.with_suffix(".csv.tmp")
    out_save.to_csv(tmp_csv, index=False, encoding="utf-8-sig")
    tmp_csv.replace(out_csv_path)

    # Ghi sidecar provenance (bảo vệ tuyệt đối schema 19 cột của CSV)
    prov_payload = {
        "schema_version": 1,
        "output_csv": str(out_csv_path),
        "output_columns": list(out_save.columns),
        "row_count": int(len(out_save)),
        "time_range_local": [str(out_save["datetime"].min()), str(out_save["datetime"].max())],
        "area_nwse": list(active_area),
        "weather_source_counts": {str(k): int(v) for k, v in out_save["weather_source"].value_counts().items()},
        "source_files": source_provenance_files,
        "ingested_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    prov_json_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_prov = prov_json_path.with_suffix(".json.tmp")
    tmp_prov.write_text(json.dumps(prov_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp_prov.replace(prov_json_path)

    print(f"\n[DONE] Đã xuất {len(out_save):,} dòng -> {out_csv_path}")
    print(f"Provenance: {prov_json_path}")
    print(f"Khoảng TG : {out_save['datetime'].min()} -> {out_save['datetime'].max()}")
    print(f"Nguồn     : {out_save['weather_source'].value_counts().to_dict()}")
    return out_save


# ============================================================
# MAIN
# ============================================================

def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Tải & trích xuất dữ liệu ERA5 (CDS) đồng bộ 01/2024–06/2026"
    )
    parser.add_argument(
        "--start-month",
        default=DEFAULT_START_MONTH,
        help="Tháng bắt đầu tải UTC (YYYY-MM, mặc định 2023-12)",
    )
    parser.add_argument(
        "--end-month",
        default=DEFAULT_END_MONTH,
        help="Tháng kết thúc tải UTC (YYYY-MM, mặc định 2026-06)",
    )
    parser.add_argument(
        "--download-only",
        action="store_true",
        help="Chỉ tải và kiểm tra file NetCDF Bronze, không trích xuất CSV",
    )
    parser.add_argument(
        "--extract-only",
        action="store_true",
        help="Chỉ trích xuất CSV từ các file NetCDF Bronze đã có sẵn",
    )
    parser.add_argument(
        "--skip-geopotential",
        action="store_true",
        help="Bỏ qua tải era5_geopotential.nc (dùng fallback cao độ tĩnh nếu chưa có)",
    )
    parser.add_argument(
        "--nc-files",
        nargs="+",
        default=None,
        help="Đường dẫn tới 1 hoặc nhiều file .nc (hoặc thư mục chứa .nc) tự tải từ bên ngoài",
    )
    parser.add_argument(
        "--area",
        default=None,
        help="Khung tọa độ N,W,S,E (mặc định: 22.0,105.25,10.0,109.75 hoặc biến môi trường ERA5_AREA)",
    )
    args = parser.parse_args(argv)
    active_area = parse_area_str(args.area) if args.area else AREA

    print("=" * 72)
    print("  ERA5 CDS BRONZE INGESTION & EXTRACTION (01/2024–06/2026)")
    print("=" * 72)

    if not args.extract_only and not args.nc_files:
        download_all_bronze(
            start_month=args.start_month,
            end_month=args.end_month,
            skip_geopotential=args.skip_geopotential,
            area=active_area,
        )

    if not args.download_only:
        extract_era5_to_province_csv(nc_inputs=args.nc_files, area=active_area)


if __name__ == "__main__":
    main()
