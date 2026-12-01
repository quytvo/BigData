"""Spark Structured Streaming & 6-Hour Event-Time Watermark Verification Suite.

Verifies:
- 4-microbatch simulation with `withWatermark("event_time", "6 hours")`:
  on-time aggregation, physical sanity filtering, late-arrival acceptance within 6h,
  and deterministic rejection of too-late arrivals (> 6h past max event time).
- Cross-file watermark-bounded deduplication, checkpoint crash-restart idempotency (0 duplicates),
  and state-store memory telemetry via `availableNow=True` micro-batches.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LAKEHOUSE_DIR = PROJECT_ROOT / "code" / "lakehouse"
if str(LAKEHOUSE_DIR) not in sys.path:
    sys.path.insert(0, str(LAKEHOUSE_DIR))

from spark_session import get_spark_session  # noqa: E402
import spark_streaming_ingest as sp_stream  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(
        app_name="Test_Structured_Streaming_Watermark",
        shuffle_partitions=4,
    )
    yield session
    session.stop()


def test_streaming_watermark_and_late_arrivals(spark, tmp_path: Path):
    """End-to-end test of 4 micro-batches with 6-hour event-time watermark."""
    report_path = tmp_path / "streaming_report.json"
    summary = sp_stream.run_demo_simulation(
        spark=spark,
        base_streaming_dir=tmp_path / "streaming",
        report_path=report_path,
        watermark_delay="6 hours",
    )

    assert report_path.exists(), "Streaming audit JSON report must be written."
    loaded_report = json.loads(report_path.read_text(encoding="utf-8"))
    assert loaded_report["watermark_delay"] == "6 hours"

    assert summary["total_rows_dropped_by_watermark"] >= 1, (
        "Expected at least 1 too-late row (07:00 < watermark 09:00) to be dropped by Spark Watermark."
    )

    records = {(r["province_name"], r["window_start"]): r for r in summary["finalized_records"]}

    assert ("Hà Nội", "2026-06-30T07:00:00") not in records, (
        "Too-late 07:00 window must be dropped by 6h watermark."
    )

    hn_08 = records[("Hà Nội", "2026-06-30T08:00:00")]
    assert hn_08["pm25_mean"] == pytest.approx(35.0, abs=1e-4)
    assert hn_08["record_count"] == 2
    assert hn_08["active_stations"] == 2

    hcm_08 = records[("HCM", "2026-06-30T08:00:00")]
    assert hcm_08["pm25_mean"] == pytest.approx(12.5, abs=1e-4)
    assert hcm_08["record_count"] == 1

    hn_10 = records[("Hà Nội", "2026-06-30T10:00:00")]
    assert hn_10["pm25_mean"] == pytest.approx(35.0, abs=1e-4)
    assert hn_10["record_count"] == 2
    assert hn_10["active_stations"] == 2

    output_dir = Path(summary["output_dir"])
    checkpoint_dir = Path(summary["checkpoint_dir"])
    assert (output_dir / "province_name=HCM").is_dir()
    assert (checkpoint_dir / "offsets").is_dir()
    assert (checkpoint_dir / "commits").is_dir()


def test_streaming_dedup_crash_restart_idempotency_and_telemetry(spark, tmp_path: Path):
    """Cross-file deduplication, checkpoint crash-restart idempotency (0 duplicates), and state telemetry."""
    inbox = tmp_path / "inbox"
    output = tmp_path / "out"
    ckpt = tmp_path / "ckpt"
    for d in (inbox, output, ckpt):
        d.mkdir(parents=True, exist_ok=True)

    def _r(st, dt, pm25):
        return {
            "province_id": "P_HN", "province_name": "Hà Nội", "station_id": st,
            "station_code": st, "station_name": st, "latitude": 21.0, "longitude": 105.8,
            "datetime": dt, "pm25": pm25, "aqi": pm25 * 1.5, "pm10": pm25 * 1.2,
        }

    sp_stream._write_csv_batch(inbox / "b1.csv", [_r("HN_01", "2026-06-30 08:00:00", 60.0)])
    sp_stream._write_csv_batch(inbox / "b2_dup.csv", [
        _r("HN_01", "2026-06-30 08:00:00", 60.0),
        _r("HN_02", "2026-06-30 08:15:00", 80.0),
    ])
    p1 = sp_stream.run_available_now_microbatch(spark, inbox, output, ckpt, watermark_delay="6 hours")
    assert all("memory_used_bytes" in p and "checkpoint_size_bytes" in p for p in p1)

    sp_stream._write_csv_batch(inbox / "b3_close.csv", [_r("HN_01", "2026-06-30 16:00:00", 90.0)])
    sp_stream.run_available_now_microbatch(spark, inbox, output, ckpt, watermark_delay="6 hours")

    # Simulate crash/restart from the same checkpoint with no new files -> 0 duplicate windows
    sp_stream.run_available_now_microbatch(spark, inbox, output, ckpt, watermark_delay="6 hours")

    rows = (
        spark.read.format("delta").load(str(output))
        .withColumn("ws", F.date_format("window_start", "yyyy-MM-dd HH:mm:ss"))
        .orderBy("ws")
        .collect()
    )
    win_08 = [r for r in rows if r["ws"] == "2026-06-30 08:00:00"]
    assert len(win_08) == 1, "Restart from checkpoint must produce 0 duplicate windows!"
    assert win_08[0]["record_count"] == 2, "Duplicate (HN_01, 08:00) across files must be deduplicated!"
    assert win_08[0]["pm25_mean"] == pytest.approx(35.0, abs=1e-4)


def test_streaming_acid_merge_into_silver_delta(spark, tmp_path: Path):
    """Unified Batch + Streaming: foreachBatch + DeltaTable.merge() ACID upserts directly into Silver Delta."""
    from datetime import datetime, timezone
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType
    from delta_io import get_delta_version, is_delta_table

    silver_delta = tmp_path / "silver_tedp_delta"
    inbox = tmp_path / "inbox_merge"
    ckpt = tmp_path / "ckpt_merge"
    inbox.mkdir(parents=True, exist_ok=True)
    ckpt.mkdir(parents=True, exist_ok=True)

    schema = StructType([
        StructField("province_name", StringType(), False),
        StructField("datetime", TimestampType(), False),
        StructField("pm25", DoubleType(), True),
        StructField("pm10", DoubleType(), True),
        StructField("aqi", DoubleType(), True),
        StructField("pm25_max", DoubleType(), True),
        StructField("n_stations_valid_pm25", IntegerType(), True),
        StructField("is_inserted", IntegerType(), True),
        StructField("pm25_imputed", IntegerType(), True),
    ])
    seed_rows = [
        ("Hà Nội", datetime(2026, 6, 30, 8, 0, tzinfo=timezone.utc), 20.0, 30.0, 40.0, 20.0, 1, 1, 1),
    ]
    (
        spark.createDataFrame(seed_rows, schema=schema)
        .write.format("delta").mode("overwrite").partitionBy("province_name").save(str(silver_delta))
    )
    assert is_delta_table(silver_delta) and get_delta_version(silver_delta) == 0

    def _r(st, dt, pm25):
        return {
            "province_id": "P_HN", "province_name": "Hà Nội", "station_id": st,
            "station_code": st, "station_name": st, "latitude": 21.0, "longitude": 105.8,
            "datetime": dt, "pm25": pm25, "aqi": pm25 * 1.5, "pm10": pm25 * 1.2,
        }

    # Batch 1 updates existing 08:00 row (pm25=30.0) and inserts new 09:00 row (pm25=40.0)
    sp_stream._write_csv_batch(inbox / "m1.csv", [
        _r("HN_01", "2026-06-30 08:00:00", 60.0),
        _r("HN_01", "2026-06-30 09:00:00", 80.0),
    ])
    sp_stream.run_streaming_merge_to_silver(spark, inbox, silver_delta, ckpt, watermark_delay="6 hours")
    # Advance watermark past 09:00 to finalize both 08:00 and 09:00 windows
    sp_stream._write_csv_batch(inbox / "m2.csv", [_r("HN_01", "2026-06-30 17:00:00", 50.0)])
    sp_stream.run_streaming_merge_to_silver(spark, inbox, silver_delta, ckpt, watermark_delay="6 hours")

    assert get_delta_version(silver_delta) >= 1
    latest = {
        r["dt"]: r
        for r in spark.read.format("delta").load(str(silver_delta))
        .withColumn("dt", F.date_format("datetime", "yyyy-MM-dd HH:mm:ss"))
        .collect()
    }
    assert len(latest) == 2
    assert latest["2026-06-30 08:00:00"]["pm25"] == pytest.approx(30.0, abs=1e-4)
    assert latest["2026-06-30 08:00:00"]["is_inserted"] == 0
    assert latest["2026-06-30 09:00:00"]["pm25"] == pytest.approx(40.0, abs=1e-4)

    # Time Travel versionAsOf=0 still sees original pre-merge row (pm25=20.0)
    v0 = spark.read.format("delta").option("versionAsOf", 0).load(str(silver_delta)).collect()
    assert len(v0) == 1 and float(v0[0]["pm25"]) == pytest.approx(20.0, abs=1e-4)
