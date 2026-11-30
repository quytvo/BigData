from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
from pathlib import Path

# Fix encoding cho terminal Windows (cp1258 khong ho tro unicode tieng Viet)
if hasattr(sys.stdout, "buffer") and getattr(sys.stdout, "encoding", "").lower() != "utf-8":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import requests
import pandas as pd
import time
from datetime import datetime, timedelta

# ============================================================
# CONFIG
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent.parent
BRONZE_DIR = BASE_DIR / "lakehouse_storage" / "bronze"
BRONZE_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://tedp.vn/api"

# Khoảng thời gian crawl cố định của dự án: 01/2024 -> 06/2026
# (2024-01-01 00:00:00 -> 2026-06-30 23:59:59 giờ Việt Nam).
#   - Ghi đè khi cần: set TEDP_START_DATE=... / TEDP_END_DATE=...
DEFAULT_START_DATE = "2024-01-01T00:00:00"
DEFAULT_END_DATE = "2026-06-30T23:59:59"
START_DATE = os.getenv("TEDP_START_DATE") or DEFAULT_START_DATE
END_DATE = os.getenv("TEDP_END_DATE") or DEFAULT_END_DATE

# Mỗi request lấy tối đa khoảng 24 giờ
CHUNK_HOURS = 24

# Số station ID gửi trong một request
STATION_BATCH_SIZE = 30

REQUEST_DELAY = 0.05
REQUEST_TIMEOUT = 30
MAX_RETRIES = 3

# Checkpoint theo THÁNG: 4 năm ~ 1.461 ngày ~ hàng nghìn request -> nếu crawl bị
# ngắt giữa chừng, chạy lại sẽ bỏ qua các tháng đã lưu đủ (resume).
#   - Bắt buộc crawl lại toàn bộ: set TEDP_FORCE_RECRAWL=1
RAW_PARTITION_DIR = BRONZE_DIR / "tedp_raw_monthly"
RAW_PARTITION_DIR.mkdir(parents=True, exist_ok=True)
FORCE_RECRAWL = os.getenv("TEDP_FORCE_RECRAWL", "0") == "1"

# High-Watermark cho Incremental Ingestion (lùi lookback_hours để đón bản ghi trạm CEM gửi trễ)
WATERMARK_FILE = BRONZE_DIR / "_tedp_watermark.json"
MANIFEST_FILE = BRONZE_DIR / "_bronze_manifest.json"
INCREMENTAL_DIR = BRONZE_DIR / "tedp_incremental"
QUARANTINE_DIR = BRONZE_DIR / "_quarantine"
DEFAULT_LOOKBACK_HOURS = int(os.getenv("TEDP_WATERMARK_LOOKBACK_HOURS", "6"))
CIRCUIT_BREAKER_THRESHOLD = int(os.getenv("TEDP_CB_THRESHOLD", "5"))

# Khung rebuild offline đồng bộ cho giai đoạn 01/2024–06/2026:
# cố định từ 2024-01-01 00:00:00 đến 2026-06-30 23:59:59.
REBUILD_START_DATE = os.getenv("TEDP_REBUILD_START", "2024-01-01T00:00:00")
REBUILD_END_DATE = os.getenv("TEDP_END_DATE") or os.getenv("TEDP_REBUILD_END", "2026-06-30T23:59:59")

RAW_COLUMNS = [
    "province_id", "province_name", "station_id", "station_code", "station_name",
    "latitude", "longitude", "datetime", "pm25", "aqi", "pm10",
]

HEADERS = {
    "Accept": "application/json",
    "User-Agent": "Mozilla/5.0"
}


# ============================================================
# HTTP HELPER
# ============================================================

session = requests.Session()
session.headers.update(HEADERS)


def get_json(url, params=None):
    """
    Gửi GET request và trả về JSON.
    """

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = session.get(
                url,
                params=params,
                timeout=REQUEST_TIMEOUT
            )

            response.raise_for_status()

            return response.json()

        except (requests.RequestException, ValueError) as e:
            print(f"[ERROR] {url} (lần {attempt}/{MAX_RETRIES})")
            print(e)
            if attempt < MAX_RETRIES:
                time.sleep(2 * attempt)

    return None


# ============================================================
# 1. LẤY DANH SÁCH TỈNH/THÀNH
# ============================================================

def get_provinces():

    url = f"{BASE_URL}/province"

    params = {
        "size": 1000
    }

    data = get_json(url, params)

    if not data:
        return []

    provinces = data.get("_embedded", {}).get("province", [])

    result = []

    for p in provinces:

        result.append({
            "province_id": p.get("id"),
            "province_name": (
                p.get("name")
                or p.get("provinceName")
                or p.get("province_name")
            )
        })

    return result


# ============================================================
# 2. LẤY DANH SÁCH TRẠM QUAN TRẮC KHÔNG KHÍ
# ============================================================

def get_stations():

    url = (
        f"{BASE_URL}/stations/search/"
        "findByIsPublicAndStationTypeAndNullableProvinceId"
    )

    params = {
        "stationType": 4,
        "isPublic": "true"
    }

    data = get_json(url, params)

    if not data:
        return []

    stations = data.get("_embedded", {}).get("stations", [])

    result = []

    for s in stations:

        result.append({
            "province_id": s.get("provinceId"),
            "station_id": s.get("stationId"),
            "station_code": s.get("stationCode"),
            "station_name": s.get("stationName"),
            "latitude": s.get("latitude"),
            "longitude": s.get("longitude"),
            "station_type": s.get("stationType"),
            "is_public": s.get("isPublic")
        })

    return result


# ============================================================
# 3. LẤY AQI + PM2.5 THEO GIỜ CHO NHIỀU TRẠM
# ============================================================

def get_hourly_aqi(station_ids, start_time, end_time):

    if not station_ids:
        return []

    url = (
        f"{BASE_URL}/aqi_hour/search/"
        "findByStationIdInAndGetTimeBetweenOrderByGetTimeDesc"
    )

    params = {
        "stationIds": ",".join(map(str, station_ids)),
        "getTimeStart": start_time,
        "getTimeEnd": end_time
    }

    data = get_json(url, params)

    # None = request lỗi sau MAX_RETRIES lần (khác với "không có dữ liệu")
    if data is None:
        return None

    if not data:
        return []

    # TEDP có thể trả dạng:
    # {"_embedded": {"aqi_hour": [...]}}
    #
    # hoặc trực tiếp là list tùy response.
    if isinstance(data, dict):

        records = (
            data.get("_embedded", {}).get("aqi_hour")
            or data.get("_embedded", {}).get("aqiHour")
            or data.get("content")
            or []
        )

    elif isinstance(data, list):

        records = data

    else:
        records = []

    return records


# ============================================================
# 4. CIRCUIT BREAKER, SCHEMA VALIDATION & QUARANTINE (DLQ)
# ============================================================

class CircuitBreakerOpenError(RuntimeError):
    """Báo hiệu Circuit Breaker đã mở do API lỗi liên tiếp vượt ngưỡng."""


class CircuitBreaker:
    """Ngắt mạch tự động sau `failure_threshold` lỗi API liên tiếp."""

    def __init__(self, failure_threshold: int = CIRCUIT_BREAKER_THRESHOLD) -> None:
        self.failure_threshold = max(1, int(failure_threshold))
        self.consecutive_failures = 0
        self.is_open = False

    def record_success(self) -> None:
        self.consecutive_failures = 0

    def record_failure(self) -> None:
        self.consecutive_failures += 1
        if self.consecutive_failures >= self.failure_threshold:
            self.is_open = True
            raise CircuitBreakerOpenError(
                f"Circuit Breaker OPEN: API thất bại {self.consecutive_failures} lần liên tiếp."
            )


def _parse_optional_float(val, field_name: str):
    """Chấp nhận None (cảm biến offline hợp lệ) hoặc số thực; từ chối chuỗi rác."""
    if val is None or val == "":
        return None, None
    if isinstance(val, bool):
        return None, f"invalid_bool_{field_name}"
    try:
        fval = float(val)
        if pd.isna(fval):
            return None, None
        return fval, None
    except (TypeError, ValueError):
        return None, f"non_numeric_{field_name}"


def validate_and_parse_aqi_records(records, station_lookup, quarantine_list=None):
    """
    Validate schema/kiểu dữ liệu từng bản ghi JSON từ TEDP.
    - Bản ghi hợp lệ (kể cả PM205=None khi trạm tạm mất cảm biến) -> trả về rows.
    - Bản ghi lỗi cấu trúc/thiếu khóa/timestamp hỏng/chuỗi rác -> đưa vào `quarantine_list`.
    """
    rows = []

    for record in records:
        if not isinstance(record, dict):
            if quarantine_list is not None:
                quarantine_list.append({"reason": "record_not_dict", "raw": repr(record)})
            continue

        station_id = record.get("stationId")
        if station_id is None or str(station_id).strip() == "":
            if quarantine_list is not None:
                quarantine_list.append({"reason": "missing_station_id", "raw": record})
            continue

        raw_time = record.get("getTime")
        if raw_time is None or not isinstance(raw_time, (str, int, float, datetime, pd.Timestamp)) or isinstance(raw_time, bool):
            if quarantine_list is not None:
                quarantine_list.append({"reason": "invalid_or_missing_getTime", "raw": record})
            continue
        try:
            parsed_time = pd.to_datetime(raw_time, errors="coerce")
        except Exception:  # noqa: BLE001
            parsed_time = pd.NaT
        if pd.isna(parsed_time):
            if quarantine_list is not None:
                quarantine_list.append({"reason": "invalid_or_missing_getTime", "raw": record})
            continue

        data = record.get("data")
        if data is None:
            data = {}
        elif not isinstance(data, dict):
            if quarantine_list is not None:
                quarantine_list.append({"reason": "data_not_dict", "raw": record})
            continue

        pm25, err_pm25 = _parse_optional_float(data.get("PM205"), "pm25")
        aqi, err_aqi = _parse_optional_float(data.get("aqi"), "aqi")
        pm10, err_pm10 = _parse_optional_float(data.get("PM10"), "pm10")
        bad_err = err_pm25 or err_aqi or err_pm10
        if bad_err is not None:
            if quarantine_list is not None:
                quarantine_list.append({"reason": bad_err, "raw": record})
            continue

        sid_str = str(station_id)
        station = station_lookup.get(sid_str, {})
        rows.append({
            "province_id": station.get("province_id"),
            "province_name": station.get("province_name"),
            "station_id": sid_str,
            "station_code": station.get("station_code"),
            "station_name": station.get("station_name"),
            "latitude": station.get("latitude"),
            "longitude": station.get("longitude"),
            "datetime": raw_time,
            "pm25": pm25,
            "aqi": aqi,
            "pm10": pm10,
        })

    return rows


def parse_aqi_records(records, station_lookup):
    """Wrapper tương thích ngược gọi validate_and_parse_aqi_records."""
    return validate_and_parse_aqi_records(records, station_lookup, quarantine_list=None)


def write_quarantine_records(quarantine_rows, quarantine_dir: Path = QUARANTINE_DIR) -> Path | None:
    """Ghi nguyên tử các bản ghi lỗi sang `_quarantine/tedp_bad_<ts>.jsonl`."""
    if not quarantine_rows:
        return None
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    ts_tag = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    out_path = quarantine_dir / f"tedp_bad_{ts_tag}.jsonl"
    tmp_path = out_path.with_suffix(".jsonl.tmp")
    lines = [json.dumps(item, ensure_ascii=False, default=str) for item in quarantine_rows]
    tmp_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    tmp_path.replace(out_path)
    return out_path


# ============================================================
# 5. CRAWL THEO CỬA SỔ THỜI GIAN (CHECKPOINT THEO THÁNG)
# ============================================================

def month_windows(start, end):
    """
    Chia [start, end] thành từng tháng dương lịch.
    Trả về (m_start, m_end, is_full_month): is_full_month = True nếu cửa sổ
    phủ trọn tháng (dùng để quyết định có lưu checkpoint hay không).
    """

    cur = start

    while cur < end:

        month_first = cur.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        next_month = (month_first + timedelta(days=32)).replace(day=1)
        m_end = min(next_month - timedelta(seconds=1), end)

        is_full = (cur == month_first) and (m_end == next_month - timedelta(seconds=1))

        yield cur, m_end, is_full

        cur = next_month


def crawl_range(
    station_ids,
    station_lookup,
    start,
    end,
    circuit_breaker: CircuitBreaker | None = None,
    quarantine_list: list | None = None,
    return_failed_stations: bool = False,
):
    """
    Crawl [start, end] theo từng khối CHUNK_HOURS giờ x STATION_BATCH_SIZE trạm.
    Tích hợp CircuitBreaker và Quarantine DLQ.
    """
    rows_out = []
    n_failed = 0
    failed_station_ids: set[str] = set()
    current_start = start

    while current_start < end:
        current_end = min(current_start + timedelta(hours=CHUNK_HOURS), end)
        start_str = current_start.strftime("%Y-%m-%dT%H:%M:%S")
        end_str = current_end.strftime("%Y-%m-%dT%H:%M:%S")
        n_records = 0

        for i in range(0, len(station_ids), STATION_BATCH_SIZE):
            batch = station_ids[i:i + STATION_BATCH_SIZE]
            records = get_hourly_aqi(batch, start_str, end_str)

            if records is None:
                n_failed += 1
                failed_station_ids.update(str(sid) for sid in batch)
                print(f"  [FAIL] {start_str} | trạm {i + 1}-{i + len(batch)}")
                if circuit_breaker is not None:
                    circuit_breaker.record_failure()
                continue

            if circuit_breaker is not None:
                circuit_breaker.record_success()

            parsed = validate_and_parse_aqi_records(records, station_lookup, quarantine_list=quarantine_list)
            rows_out.extend(parsed)
            n_records += len(parsed)
            time.sleep(REQUEST_DELAY)

        print(f"  {start_str} -> {end_str}: {n_records} records")
        current_start = current_end

    if return_failed_stations:
        return rows_out, n_failed, failed_station_ids
    return rows_out, n_failed


# ============================================================
# 6. MAIN CRAWLER
# ============================================================

def crawl():

    print("=" * 70)
    print("TEDP AQI / PM2.5 CRAWLER")
    print("=" * 70)

    # --------------------------------------------------------
    # Provinces
    # --------------------------------------------------------

    print("\n[1/4] Getting provinces...")

    provinces = get_provinces()

    print(f"Found {len(provinces)} provinces")

    province_lookup = {
        str(p["province_id"]): p["province_name"]
        for p in provinces
    }

    # --------------------------------------------------------
    # Stations
    # --------------------------------------------------------

    print("\n[2/4] Getting air-quality stations...")

    stations = get_stations()

    print(f"Found {len(stations)} stations")

    # Gắn province name
    for station in stations:

        province_id = str(station["province_id"])

        station["province_name"] = province_lookup.get(
            province_id,
            "Unknown"
        )

    # Lookup station
    station_lookup = {
        str(s["station_id"]): s
        for s in stations
    }

    # --------------------------------------------------------
    # Save station list
    # --------------------------------------------------------

    stations_df = pd.DataFrame(stations)

    stations_file = BRONZE_DIR / "tedp_stations.csv"
    stations_df.to_csv(
        stations_file,
        index=False,
        encoding="utf-8-sig"
    )

    print(f"Saved: {stations_file}")

    # --------------------------------------------------------
    # Time range (mặc định 4 năm gần nhất) + crawl theo từng THÁNG
    # --------------------------------------------------------

    start = datetime.fromisoformat(START_DATE)
    end = datetime.fromisoformat(END_DATE)

    total_hours = int(
        (end - start).total_seconds() / 3600
    )

    print(
        f"\nTime range: {start} -> {end}"
    )

    print(
        f"Approximately {total_hours:,} hours "
        f"(~{total_hours / 24 / 365.25:.2f} năm)"
    )

    station_ids = [
        s["station_id"]
        for s in stations
        if s["station_id"]
    ]

    print(f"Checkpoint dir: {RAW_PARTITION_DIR}")

    month_frames = []
    n_skipped, n_crawled, n_incomplete = 0, 0, 0

    for m_start, m_end, is_full_month in month_windows(start, end):

        tag = m_start.strftime("%Y-%m")
        part_file = RAW_PARTITION_DIR / f"tedp_{tag}.csv"

        # Tháng đã crawl đủ trước đó -> bỏ qua (resume)
        if is_full_month and part_file.exists() and not FORCE_RECRAWL:
            month_frames.append(
                pd.read_csv(part_file, dtype={"province_id": str, "station_id": str})
            )
            n_skipped += 1
            print(f"\n[SKIP] {tag}: đã có checkpoint {part_file.name}")
            continue

        print(f"\n[MONTH] {tag}: {m_start} -> {m_end}")

        rows, n_failed = crawl_range(
            station_ids,
            station_lookup,
            m_start,
            m_end
        )

        month_df = pd.DataFrame(rows, columns=RAW_COLUMNS)
        month_frames.append(month_df)
        n_crawled += 1

        # Chỉ lưu checkpoint khi tháng TRỌN VẸN và KHÔNG có request lỗi
        # -> lần chạy sau sẽ crawl lại các tháng thiếu/lỗi.
        if is_full_month and n_failed == 0:
            month_df.to_csv(part_file, index=False, encoding="utf-8-sig")
            print(f"  -> {len(month_df):,} records, lưu {part_file.name}")
        else:
            n_incomplete += 1
            reason = "tháng chưa trọn" if not is_full_month else f"{n_failed} request lỗi"
            print(f"  -> {len(month_df):,} records, KHÔNG lưu checkpoint ({reason})")

    print(
        f"\nTháng: crawl mới {n_crawled} | bỏ qua (đã có) {n_skipped} | "
        f"chưa checkpoint {n_incomplete}"
    )

    finalize_and_save_bronze(month_frames, start, end, stations_file=stations_file)


def finalize_and_save_bronze(month_frames, start, end, stations_file=None):
    print("\n[3/4] Creating dataset...")

    month_frames = [f for f in month_frames if not f.empty]

    if not month_frames:
        print("No data returned.")
        return

    df = pd.concat(month_frames, ignore_index=True)

    # --------------------------------------------------------
    # Convert datetime
    # --------------------------------------------------------

    df["datetime"] = pd.to_datetime(
        df["datetime"],
        errors="coerce"
    )

    # --------------------------------------------------------
    # Convert numeric columns
    # --------------------------------------------------------

    numeric_columns = [
        "latitude",
        "longitude",
        "pm25",
        "aqi",
        "pm10",
    ]

    for column in numeric_columns:
        if column in df.columns:
            df[column] = pd.to_numeric(
                df[column],
                errors="coerce"
            )

    # --------------------------------------------------------
    # Remove duplicate records deterministically
    # --------------------------------------------------------

    df = df.drop_duplicates(
        subset=[
            "station_id",
            "datetime"
        ],
        keep="first",
    )

    # Chỉ giữ bản ghi nằm trong cửa sổ mục tiêu (biên chunk/tháng có thể trả dư)
    df = df[
        (df["datetime"] >= start) & (df["datetime"] <= end)
    ]

    # --------------------------------------------------------
    # Sort & format datetime ("%Y-%m-%d %H:%M:%S" cho Spark compatibility)
    # --------------------------------------------------------

    df = df.sort_values(
        [
            "province_name",
            "station_name",
            "datetime"
        ]
    ).reset_index(drop=True)

    df["datetime"] = df["datetime"].dt.strftime("%Y-%m-%d %H:%M:%S")
    df = df[RAW_COLUMNS]

    # --------------------------------------------------------
    # Save
    # --------------------------------------------------------

    output_file = BRONZE_DIR / "tedp_aqi_pm25_hourly.csv"
    tmp_out = output_file.with_suffix(".csv.tmp")
    df.to_csv(
        tmp_out,
        index=False,
        encoding="utf-8-sig"
    )
    tmp_out.replace(output_file)

    # ========================================================
    # COVERAGE REPORT
    # ========================================================

    print("\n[4/4] Coverage report")
    print("=" * 70)

    print(
        f"Total records : {len(df):,}"
    )

    print(
        f"Stations      : "
        f"{df['station_id'].nunique():,}"
    )

    print(
        f"Provinces     : "
        f"{df['province_id'].nunique():,}"
    )

    print(
        f"PM2.5 records : "
        f"{df['pm25'].notna().sum():,}"
    )

    print(
        f"Date range    : "
        f"{df['datetime'].min()} -> "
        f"{df['datetime'].max()}"
    )

    print("\nProvince coverage:")

    coverage = (
        df.groupby(
            ["province_id", "province_name"]
        )
        .agg(
            stations=(
                "station_id",
                "nunique"
            ),
            records=(
                "station_id",
                "size"
            ),
            pm25_records=(
                "pm25",
                "count"
            )
        )
        .reset_index()
    )

    print(
        coverage.to_string(index=False)
    )

    coverage_file = BRONZE_DIR / "tedp_province_coverage.csv"
    coverage.to_csv(
        coverage_file,
        index=False,
        encoding="utf-8-sig"
    )

    # --------------------------------------------------------
    # Station coverage: kiểm tra độ phủ từng trạm trên cửa sổ mục tiêu
    # --------------------------------------------------------

    expected_hours = int((end - start).total_seconds() // 3600) + 1

    station_cov = (
        df.groupby(["province_name", "station_code", "station_id"])
        .agg(
            first_time=("datetime", "min"),
            last_time=("datetime", "max"),
            records=("datetime", "size"),
            pm25_records=("pm25", "count"),
        )
        .reset_index()
    )
    station_cov["pm25_coverage_pct"] = (
        100 * station_cov["pm25_records"] / expected_hours
    ).round(2)
    station_cov = station_cov.sort_values(["province_name", "station_code"])

    print(f"\nStation coverage (trên {expected_hours:,} giờ của cửa sổ):")
    print(
        station_cov[
            ["province_name", "station_code", "first_time", "last_time", "pm25_coverage_pct"]
        ].to_string(index=False)
    )

    station_cov_file = BRONZE_DIR / "tedp_station_coverage.csv"
    station_cov.to_csv(
        station_cov_file,
        index=False,
        encoding="utf-8-sig"
    )

    print("\nFiles created:")
    if stations_file is not None:
        print(f"  - {stations_file}")
    print(f"  - {output_file}")
    print(f"  - {coverage_file}")
    print(f"  - {station_cov_file}")

    if len(df) > 0:
        st_wms = (
            df.groupby(df["station_id"].astype(str))["datetime"]
            .max()
            .to_dict()
        )
        wm_path = save_watermark(
            last_event_time=df["datetime"].max(),
            total_records=len(df),
            lookback_hours=DEFAULT_LOOKBACK_HOURS,
            source="finalize_and_save_bronze",
            station_watermarks=st_wms,
        )
        print(f"  - {wm_path} (Per-Station Watermark v2 -> {df['datetime'].max()}, {len(st_wms)} trạm)")


# ============================================================
# PER-STATION WATERMARK V2, APPEND-ONLY & COMMIT MANIFEST
# ============================================================

def compute_file_sha256(file_path: Path, chunk_size: int = 1024 * 1024) -> str:
    """Tính mã băm SHA-256 cho tệp dữ liệu Bronze."""
    h = hashlib.sha256()
    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def load_watermark(watermark_path: Path = WATERMARK_FILE) -> dict | None:
    """Đọc trạng thái High-Watermark hiện tại từ JSON."""
    if not watermark_path.exists():
        return None
    try:
        return json.loads(watermark_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def save_watermark(
    last_event_time: str | datetime,
    total_records: int,
    lookback_hours: int = DEFAULT_LOOKBACK_HOURS,
    source: str = "incremental",
    watermark_path: Path = WATERMARK_FILE,
    station_watermarks: dict[str, str] | None = None,
) -> Path:
    """Ghi nguyên tử (atomic write) Per-Station Watermark v2 (giữ gương last_event_time)."""
    if isinstance(last_event_time, datetime):
        ts_str = last_event_time.strftime("%Y-%m-%d %H:%M:%S")
    else:
        ts_str = pd.to_datetime(last_event_time).strftime("%Y-%m-%d %H:%M:%S")

    norm_st_wms: dict[str, str] = {}
    if station_watermarks:
        for sid, val in sorted(station_watermarks.items(), key=lambda kv: str(kv[0])):
            if isinstance(val, datetime):
                norm_st_wms[str(sid)] = val.strftime("%Y-%m-%d %H:%M:%S")
            else:
                norm_st_wms[str(sid)] = pd.to_datetime(val).strftime("%Y-%m-%d %H:%M:%S")

    payload = {
        "schema_version": 2,
        "last_event_time": ts_str,
        "global_last_event_time": ts_str,
        "lookback_hours": int(lookback_hours),
        "total_records": int(total_records),
        "station_count": len(norm_st_wms),
        "station_watermarks": norm_st_wms,
        "source": source,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    watermark_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = watermark_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp_path.replace(watermark_path)
    return watermark_path


def load_manifest(manifest_path: Path = MANIFEST_FILE) -> dict:
    """Đọc Commit Manifest Bronze; trả về cấu trúc rỗng chuẩn nếu chưa tồn tại."""
    if manifest_path.exists():
        try:
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and "batches" in data:
                return data
        except (OSError, ValueError):
            pass
    return {
        "schema_version": 1,
        "global_last_event_time": None,
        "station_watermarks": {},
        "batches": [],
        "updated_at": None,
    }


def save_manifest(manifest: dict, manifest_path: Path = MANIFEST_FILE) -> Path:
    """Ghi nguyên tử Commit Manifest (`_bronze_manifest.json`)."""
    manifest = dict(manifest)
    manifest["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = manifest_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp_path.replace(manifest_path)
    return manifest_path


def init_watermark_from_bronze(
    lookback_hours: int = DEFAULT_LOOKBACK_HOURS,
    bronze_dir: Path | None = None,
) -> dict:
    """Khởi tạo/đồng bộ offline Per-Station Watermark v2 từ `tedp_aqi_pm25_hourly.csv`."""
    b_dir = Path(bronze_dir) if bronze_dir else BRONZE_DIR
    bronze_csv = b_dir / "tedp_aqi_pm25_hourly.csv"
    wm_file = b_dir / "_tedp_watermark.json"
    if not bronze_csv.exists():
        raise FileNotFoundError(f"Không tìm thấy Bronze CSV tại: {bronze_csv}")

    df_dt = pd.read_csv(bronze_csv, usecols=["station_id", "datetime"], dtype={"station_id": str})
    df_dt["datetime_parsed"] = pd.to_datetime(df_dt["datetime"], errors="coerce")
    df_valid = df_dt.dropna(subset=["datetime_parsed"])
    if df_valid.empty:
        raise ValueError("Cột datetime trong tedp_aqi_pm25_hourly.csv không có giá trị hợp lệ.")

    max_dt = df_valid["datetime_parsed"].max().to_pydatetime()
    st_wms = (
        df_valid.groupby("station_id")["datetime_parsed"]
        .max()
        .dt.strftime("%Y-%m-%d %H:%M:%S")
        .to_dict()
    )
    wm_path = save_watermark(
        last_event_time=max_dt,
        total_records=len(df_dt),
        lookback_hours=lookback_hours,
        source="init_from_bronze_csv",
        watermark_path=wm_file,
        station_watermarks=st_wms,
    )
    wm = load_watermark(wm_path)
    print(f"[WATERMARK] Đã đồng bộ Per-Station Watermark v2 ({len(st_wms)} trạm) tại: {wm_path}")
    return wm


def crawl_incremental(
    lookback_hours: int = DEFAULT_LOOKBACK_HOURS,
    end_str: str | None = None,
    bronze_dir: Path | None = None,
    failure_threshold: int = CIRCUIT_BREAKER_THRESHOLD,
) -> dict:
    """
    Incremental Ingestion dùng Per-Station Watermark v2 + Append-Only Batch + Atomic Commit Manifest:
    - Tính cửa sổ kéo riêng cho từng trạm (`station_last_dt - lookback_hours`), gom nhóm trạm cùng mốc
      để vừa giữ batching 30 trạm/request vừa không bỏ sót trạm trễ >6h.
    - Trạm mới chưa có trong `station_watermarks` dùng fallback `global_last_event_time - lookback_hours`.
    - Ghi batch mới bất biến vào `tedp_incremental/batch_<ts>.csv` (11 cột RAW_COLUMNS, O(dN) I/O),
      tính SHA-256, commit nguyên tử vào `_bronze_manifest.json`, và chỉ tiến watermark cho trạm 0 lỗi.
    - Tách bản ghi lỗi sang `_quarantine/tedp_bad_<ts>.jsonl` và dừng sớm bằng CircuitBreaker.
    """
    b_dir = Path(bronze_dir) if bronze_dir else BRONZE_DIR
    bronze_csv = b_dir / "tedp_aqi_pm25_hourly.csv"
    wm_file = b_dir / "_tedp_watermark.json"
    manifest_file = b_dir / "_bronze_manifest.json"
    inc_dir = b_dir / "tedp_incremental"
    quarantine_dir = b_dir / "_quarantine"

    print("=" * 70)
    print(f"TEDP INCREMENTAL CRAWLER (PER-STATION WATERMARK + APPEND-ONLY | LOOKBACK {lookback_hours}H)")
    print("=" * 70)

    manifest = load_manifest(manifest_file)
    wm = load_watermark(wm_file)
    if wm is None and bronze_csv.exists():
        wm = init_watermark_from_bronze(lookback_hours=lookback_hours, bronze_dir=b_dir)

    station_watermarks: dict[str, str] = {}
    if wm and isinstance(wm.get("station_watermarks"), dict):
        station_watermarks.update({str(k): str(v) for k, v in wm["station_watermarks"].items()})
    if isinstance(manifest.get("station_watermarks"), dict):
        for k, v in manifest["station_watermarks"].items():
            sk = str(k)
            if sk not in station_watermarks or str(v) > station_watermarks[sk]:
                station_watermarks[sk] = str(v)

    global_last_str = (
        manifest.get("global_last_event_time")
        or (wm.get("global_last_event_time") if wm else None)
        or (wm.get("last_event_time") if wm else None)
    )
    global_last_dt = datetime.fromisoformat(global_last_str) if global_last_str else None
    target_end = (
        datetime.fromisoformat(end_str)
        if end_str
        else datetime.now().replace(minute=59, second=59, microsecond=0)
    )

    provinces = get_provinces()
    province_map = {str(p["province_id"]): p["province_name"] for p in provinces if p.get("province_id") is not None}
    stations = get_stations()
    if not stations:
        print("No stations found.")
        return {"status": "no_stations", "new_rows": 0, "quarantined": 0, "batch_file": None}

    station_lookup: dict[str, dict] = {}
    station_ids: list[str] = []
    for s in stations:
        sid = s.get("station_id")
        if sid is None or str(sid).strip() == "":
            continue
        sid_str = str(sid)
        pid_str = str(s.get("province_id")) if s.get("province_id") is not None else ""
        s_norm = dict(s)
        s_norm["station_id"] = sid_str
        s_norm["province_id"] = pid_str
        s_norm["province_name"] = province_map.get(pid_str, s.get("province_name") or "Unknown")
        station_lookup[sid_str] = s_norm
        station_ids.append(sid_str)

    # Gom nhóm các trạm theo effective_start (làm tròn theo giờ) để tránh trạm nhanh bỏ sót trạm chậm
    start_groups: dict[datetime, list[str]] = {}
    for sid_str in station_ids:
        st_wm_str = station_watermarks.get(sid_str)
        if st_wm_str:
            base_dt = datetime.fromisoformat(st_wm_str)
            eff_start = (base_dt - timedelta(hours=int(lookback_hours))).replace(minute=0, second=0, microsecond=0)
        elif global_last_dt is not None:
            eff_start = (global_last_dt - timedelta(hours=int(lookback_hours))).replace(minute=0, second=0, microsecond=0)
        else:
            eff_start = datetime.fromisoformat(START_DATE)

        if eff_start < target_end:
            start_groups.setdefault(eff_start, []).append(sid_str)

    if not start_groups:
        print(f"[WATERMARK] Toàn bộ {len(station_ids)} trạm đã cập nhật đến >= {target_end}. Không cần gọi API.")
        return {"status": "up_to_date", "new_rows": 0, "quarantined": 0, "batch_file": None}

    cb = CircuitBreaker(failure_threshold=failure_threshold)
    quarantine_rows: list[dict] = []
    all_rows: list[dict] = []
    total_failed_reqs = 0
    failed_station_ids: set[str] = set()
    circuit_tripped = False

    for grp_start in sorted(start_groups.keys()):
        grp_sids = start_groups[grp_start]
        print(f"[GROUP] {len(grp_sids)} trạm | {grp_start} -> {target_end}")
        try:
            rows, n_failed, grp_failed_sids = crawl_range(
                grp_sids,
                station_lookup,
                grp_start,
                target_end,
                circuit_breaker=cb,
                quarantine_list=quarantine_rows,
                return_failed_stations=True,
            )
            all_rows.extend(rows)
            total_failed_reqs += n_failed
            failed_station_ids.update(grp_failed_sids)
        except CircuitBreakerOpenError as exc:
            print(f"[CIRCUIT BREAKER] {exc}")
            failed_station_ids.update(grp_sids)
            circuit_tripped = True
            break

    quarantine_path = write_quarantine_records(quarantine_rows, quarantine_dir=quarantine_dir)
    if quarantine_path is not None:
        print(f"[QUARANTINE] Đã tách {len(quarantine_rows):,} bản ghi lỗi -> {quarantine_path}")

    new_df = pd.DataFrame(all_rows, columns=RAW_COLUMNS)
    if new_df.empty:
        print(f"[INCREMENTAL] Không có bản ghi hợp lệ mới (failed_reqs={total_failed_reqs}); giữ nguyên manifest/watermark.")
        return {
            "status": "circuit_open" if circuit_tripped else "empty",
            "new_rows": 0,
            "quarantined": len(quarantine_rows),
            "failed_stations": sorted(failed_station_ids),
            "batch_file": None,
        }

    new_df["datetime"] = pd.to_datetime(new_df["datetime"], errors="coerce")
    new_df = new_df.dropna(subset=["datetime"])
    for col in ("latitude", "longitude", "pm25", "aqi", "pm10"):
        if col in new_df.columns:
            new_df[col] = pd.to_numeric(new_df[col], errors="coerce")

    new_df = (
        new_df.drop_duplicates(subset=["station_id", "datetime"], keep="last")
        .sort_values(["province_name", "station_name", "datetime"])
        .reset_index(drop=True)
    )
    batch_min_dt = new_df["datetime"].min().strftime("%Y-%m-%d %H:%M:%S")
    batch_max_dt = new_df["datetime"].max().strftime("%Y-%m-%d %H:%M:%S")
    per_st_max = (
        new_df.groupby(new_df["station_id"].astype(str))["datetime"]
        .max()
        .dt.strftime("%Y-%m-%d %H:%M:%S")
        .to_dict()
    )
    new_df["datetime"] = new_df["datetime"].dt.strftime("%Y-%m-%d %H:%M:%S")
    new_df = new_df[RAW_COLUMNS]

    # Append-only batch file (KHÔNG đọc/ghi lại toàn bộ 93MB master CSV -> O(dN) write!)
    inc_dir.mkdir(parents=True, exist_ok=True)
    batch_name = f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}.csv"
    batch_path = inc_dir / batch_name
    tmp_batch = batch_path.with_suffix(".csv.tmp")
    new_df.to_csv(tmp_batch, index=False, encoding="utf-8-sig")
    tmp_batch.replace(batch_path)
    batch_sha256 = compute_file_sha256(batch_path)
    batch_bytes = batch_path.stat().st_size

    # Chỉ tiến watermark cho các trạm KHÔNG có request lỗi trong phiên này
    for sid_str, max_ts in per_st_max.items():
        if sid_str in failed_station_ids:
            continue
        prev = station_watermarks.get(sid_str)
        if prev is None or max_ts > prev:
            station_watermarks[sid_str] = max_ts

    new_global_max = max(station_watermarks.values()) if station_watermarks else batch_max_dt
    ingested_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    batch_entry = {
        "batch_id": batch_path.stem,
        "relative_path": f"tedp_incremental/{batch_name}",
        "row_count": int(len(new_df)),
        "size_bytes": int(batch_bytes),
        "sha256": batch_sha256,
        "min_datetime": batch_min_dt,
        "max_datetime": batch_max_dt,
        "ingested_at": ingested_at,
        "quarantined_rows": len(quarantine_rows),
        "failed_stations": sorted(failed_station_ids),
        "compacted": False,
    }
    manifest.setdefault("batches", []).append(batch_entry)
    manifest["global_last_event_time"] = new_global_max
    manifest["station_watermarks"] = dict(sorted(station_watermarks.items()))
    save_manifest(manifest, manifest_file)

    prev_total = int(wm.get("total_records", 0)) if wm else 0
    save_watermark(
        last_event_time=new_global_max,
        total_records=prev_total + len(new_df),
        lookback_hours=lookback_hours,
        source="incremental_append_only",
        watermark_path=wm_file,
        station_watermarks=station_watermarks,
    )

    print(
        f"[APPEND-ONLY] Đã commit {len(new_df):,} dòng ({batch_bytes:,} bytes, sha256={batch_sha256[:12]}...) "
        f"-> {batch_path.name} | Manifest: {manifest_file.name}"
    )
    return {
        "status": "partial_circuit_open" if circuit_tripped else "committed",
        "new_rows": int(len(new_df)),
        "bytes_written": int(batch_bytes),
        "sha256": batch_sha256,
        "quarantined": len(quarantine_rows),
        "failed_stations": sorted(failed_station_ids),
        "batch_file": str(batch_path),
    }


def compact_bronze(bronze_dir: Path | None = None, verify_checksum: bool = True) -> dict:
    """
    Hợp nhất các append-only batch ĐÃ COMMIT trong `_bronze_manifest.json` vào
    `tedp_aqi_pm25_hourly.csv` (chiếu chặt 11 cột RAW_COLUMNS, bỏ qua file mồ côi chưa commit).
    """
    b_dir = Path(bronze_dir) if bronze_dir else BRONZE_DIR
    bronze_csv = b_dir / "tedp_aqi_pm25_hourly.csv"
    manifest_file = b_dir / "_bronze_manifest.json"
    wm_file = b_dir / "_tedp_watermark.json"

    manifest = load_manifest(manifest_file)
    pending_batches = [b for b in manifest.get("batches", []) if not b.get("compacted", False)]
    if not pending_batches:
        print("[COMPACT] Không có batch incremental mới nào cần hợp nhất.")
        return {"compacted_batches": 0, "total_rows": 0}

    frames = []
    if bronze_csv.exists():
        frames.append(
            pd.read_csv(
                bronze_csv,
                dtype={"province_id": str, "station_id": str, "station_code": str},
                low_memory=False,
            )
        )

    for entry in pending_batches:
        rel_path = entry["relative_path"]
        b_path = b_dir / rel_path
        if not b_path.exists():
            raise FileNotFoundError(f"Thiếu batch đã commit trong manifest: {b_path}")
        if verify_checksum:
            actual_sha = compute_file_sha256(b_path)
            if actual_sha != entry["sha256"]:
                raise ValueError(
                    f"Checksum mismatch cho {b_path.name}: expected={entry['sha256']} actual={actual_sha}"
                )
        frames.append(
            pd.read_csv(
                b_path,
                dtype={"province_id": str, "station_id": str, "station_code": str},
                low_memory=False,
            )
        )

    merged = pd.concat(frames, ignore_index=True)
    merged["datetime"] = pd.to_datetime(merged["datetime"], errors="coerce")
    merged = merged.dropna(subset=["datetime"])
    for col in ("latitude", "longitude", "pm25", "aqi", "pm10"):
        if col in merged.columns:
            merged[col] = pd.to_numeric(merged[col], errors="coerce")

    merged = (
        merged.drop_duplicates(subset=["station_id", "datetime"], keep="last")
        .sort_values(["province_name", "station_name", "datetime"])
        .reset_index(drop=True)
    )
    prev_wm = load_watermark(wm_file) or {}
    preserved_lookback = int(prev_wm.get("lookback_hours", DEFAULT_LOOKBACK_HOURS))
    prev_st_wms = dict(manifest.get("station_watermarks") or {})
    protected_failed_sids: set[str] = set()
    for entry in pending_batches:
        protected_failed_sids.update(str(s) for s in entry.get("failed_stations", []))

    computed_st_wms = (
        merged.groupby(merged["station_id"].astype(str))["datetime"]
        .max()
        .dt.strftime("%Y-%m-%d %H:%M:%S")
        .to_dict()
    )
    st_wms = dict(computed_st_wms)
    for sid in protected_failed_sids:
        if sid in prev_st_wms:
            st_wms[sid] = prev_st_wms[sid]
        else:
            st_wms.pop(sid, None)

    global_max = max(st_wms.values()) if st_wms else merged["datetime"].max().strftime("%Y-%m-%d %H:%M:%S")
    merged["datetime"] = merged["datetime"].dt.strftime("%Y-%m-%d %H:%M:%S")
    # Ràng buộc cứng: chỉ ghi đúng 11 cột chuẩn RAW_COLUMNS (bảo vệ PySpark & E2E tests)
    merged = merged[RAW_COLUMNS]

    tmp_csv = bronze_csv.with_suffix(".csv.tmp")
    merged.to_csv(tmp_csv, index=False, encoding="utf-8-sig")
    tmp_csv.replace(bronze_csv)

    for entry in pending_batches:
        entry["compacted"] = True
        entry["compacted_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    manifest["global_last_event_time"] = global_max
    manifest["station_watermarks"] = dict(sorted(st_wms.items()))
    save_manifest(manifest, manifest_file)
    save_watermark(
        last_event_time=global_max,
        total_records=len(merged),
        lookback_hours=preserved_lookback,
        source="compact_bronze",
        watermark_path=wm_file,
        station_watermarks=st_wms,
    )
    print(f"[COMPACT] Đã hợp nhất {len(pending_batches)} batch -> {bronze_csv} ({len(merged):,} dòng, 11 cột chuẩn).")
    return {"compacted_batches": len(pending_batches), "total_rows": int(len(merged))}


def rebuild_from_raw(start_str=REBUILD_START_DATE, end_str=REBUILD_END_DATE):
    """
    Tái tạo offline `lakehouse_storage/bronze/tedp_aqi_pm25_hourly.csv` từ các
    phân vùng tháng `lakehouse_storage/bronze/tedp_raw_monthly/tedp_*.csv`
    cho giai đoạn 01/2024–06/2026 (kèm buffer 12/2023).
    """
    print("=" * 70)
    print("TEDP OFFLINE BRONZE REBUILD (01/2024–06/2026 + 12/2023 buffer)")
    print("=" * 70)

    start = datetime.fromisoformat(start_str)
    end = datetime.fromisoformat(end_str)
    part_files = sorted(RAW_PARTITION_DIR.glob("tedp_*.csv"))
    if not part_files:
        raise FileNotFoundError(f"Không tìm thấy file tedp_*.csv trong {RAW_PARTITION_DIR}")

    print(f"Input dir  : {RAW_PARTITION_DIR} ({len(part_files)} files)")
    print(f"Date range : {start} -> {end}")

    month_frames = []
    for part_file in part_files:
        part_df = pd.read_csv(
            part_file,
            dtype={"province_id": str, "station_id": str, "station_code": str},
            low_memory=False,
        )
        if not part_df.empty:
            month_frames.append(part_df)

    finalize_and_save_bronze(month_frames, start, end)


# ============================================================
# RUN
# ============================================================

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="TEDP Bronze crawler / offline rebuild / Per-Station Watermark incremental ingestion"
    )
    parser.add_argument(
        "--rebuild-from-raw",
        action="store_true",
        help="Tái tạo tedp_aqi_pm25_hourly.csv offline từ tedp_raw_monthly/*.csv (mặc định 2024-01-01..2026-06-30)",
    )
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Kéo gia tăng theo Per-Station Watermark v2, ghi append-only + SHA-256 + Commit Manifest",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Hợp nhất các batch incremental đã commit trong _bronze_manifest.json vào tedp_aqi_pm25_hourly.csv (11 cột chuẩn)",
    )
    parser.add_argument(
        "--init-watermark",
        action="store_true",
        help="Khởi tạo/đồng bộ offline Per-Station Watermark v2 (_tedp_watermark.json) từ tedp_aqi_pm25_hourly.csv",
    )
    parser.add_argument(
        "--lookback-hours",
        type=int,
        default=DEFAULT_LOOKBACK_HOURS,
        help=f"Số giờ lùi từ Watermark mỗi trạm để đón dữ liệu gửi trễ (mặc định: {DEFAULT_LOOKBACK_HOURS}h)",
    )
    parser.add_argument(
        "--start",
        default=REBUILD_START_DATE,
        help="ISO start datetime cho --rebuild-from-raw",
    )
    parser.add_argument(
        "--end",
        default=REBUILD_END_DATE,
        help="ISO end datetime cho --rebuild-from-raw hoặc --incremental",
    )
    args = parser.parse_args()
    if args.init_watermark:
        init_watermark_from_bronze(lookback_hours=args.lookback_hours)
    elif args.compact:
        compact_bronze()
    elif args.incremental:
        crawl_incremental(lookback_hours=args.lookback_hours, end_str=args.end)
    elif args.rebuild_from_raw:
        rebuild_from_raw(args.start, args.end)
    else:
        crawl()