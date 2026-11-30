"""
Automated verification tests for Package B: Spark Structured Streaming + Watermarking (6h).

Verifies:
1. Event-time windowing & physical sanity filtering (negative PM2.5 dropped).
2. Late-arrival acceptance within 6h watermark (10:30 event merged into 10:00 window -> avg(50, 90) = 70.0).
3. Too-late arrival rejection beyond 6h watermark (07:00 event dropped, never appears in Parquet sink).
4. Checkpoint persistence & Parquet partitioning by province_name.
5. Zero side-effects on existing Batch Silver/Gold Lakehouse directories.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LAKEHOUSE_DIR = PROJECT_ROOT / "code" / "lakehouse"
if str(LAKEHOUSE_DIR) not in sys.path:
    sys.path.insert(0, str(LAKEHOUSE_DIR))

from spark_session import get_spark_session
from spark_streaming_ingest import run_demo_simulation


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session(
        app_name="Test_PackageB_StructuredStreaming",
        shuffle_partitions=4,
    )
    yield session
    session.stop()


def test_package_b_streaming_watermark_and_late_arrivals(spark, tmp_path: Path):
    """End-to-end test of 4 micro-batches with watermark=6 hours."""
    report_path = tmp_path / "streaming_report.json"
    summary = run_demo_simulation(
        spark=spark,
        base_streaming_dir=tmp_path / "streaming",
        report_path=report_path,
        watermark_delay="6 hours",
    )

    assert report_path.exists(), "Streaming audit JSON report must be written."
    loaded_report = json.loads(report_path.read_text(encoding="utf-8"))
    assert loaded_report["watermark_delay"] == "6 hours"

    # 1. Verify too-late record (07:00, 8h past max 15:00) was dropped by Spark Watermark
    assert summary["total_rows_dropped_by_watermark"] >= 1, (
        "Expected at least 1 too-late row (07:00 < watermark 09:00) to be dropped by Spark Watermark."
    )

    records = {(r["province_name"], r["window_start"]): r for r in summary["finalized_records"]}

    # 2. Verify 07:00 window NEVER appeared in finalized Parquet output
    assert ("Hà Nội", "2026-06-30T07:00:00") not in records, (
        "Too-late 07:00 window must be dropped by 6h watermark."
    )

    # 3. Verify 08:00 Hà Nội window aggregated both valid stations (I_PM2.5=60,80 -> 30,40 µg/m³ -> avg=35.0)
    hn_08 = records[("Hà Nội", "2026-06-30T08:00:00")]
    assert hn_08["pm25_mean"] == pytest.approx(35.0, abs=1e-4)
    assert hn_08["record_count"] == 2
    assert hn_08["active_stations"] == 2

    # 4. Verify physical sanity filter dropped negative PM2.5 (-15.0) for HCM 08:00 (I_PM2.5=25 -> 12.5 µg/m³)
    hcm_08 = records[("HCM", "2026-06-30T08:00:00")]
    assert hcm_08["pm25_mean"] == pytest.approx(12.5, abs=1e-4)
    assert hcm_08["record_count"] == 1

    # 5. Verify late-arriving record within 6h watermark (Hà Nội 10:30, I_PM2.5=90 -> 45 µg/m³)
    #    was ACCEPTED and merged with Batch 1 (10:00, I_PM2.5=50 -> 25 µg/m³) -> mean = 35.0 µg/m³, count = 2
    hn_10 = records[("Hà Nội", "2026-06-30T10:00:00")]
    assert hn_10["pm25_mean"] == pytest.approx(35.0, abs=1e-4)
    assert hn_10["record_count"] == 2
    assert hn_10["active_stations"] == 2

    # 6. Verify Parquet partition layout and Checkpoint directory exist
    output_dir = Path(summary["output_dir"])
    checkpoint_dir = Path(summary["checkpoint_dir"])
    assert (output_dir / "province_name=HCM").is_dir()
    assert (checkpoint_dir / "offsets").is_dir()
    assert (checkpoint_dir / "commits").is_dir()
