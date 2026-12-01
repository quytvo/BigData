"""
spark_streaming_ingest.py
=========================
Package B: Spark Structured Streaming + Event-Time Watermarking (Velocity Pillar).

Standalone, zero-risk Structured Streaming module demonstrating real-time CEM
station telemetry ingestion using Spark File-Stream Source (no Kafka cluster
required), Event-Time Watermarking (default 6 hours), bounded State Store
aggregation into 1-hour province windows, and fault-tolerant Parquet append
with Checkpointing.

Completely isolated from the Batch Medallion Lakehouse (`silver/tedp_province`,
`gold/global_ann_features`) and trained Global ANN model.

Usage:
    # Run deterministic 4-batch demo proving late-arrival handling & watermark drop
    python code/lakehouse/spark_streaming_ingest.py --mode demo

    # Run continuous file-stream watcher (e.g. for Spark UI tab inspection)
    python code/lakehouse/spark_streaming_ingest.py --mode live --keep-ui
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Fix console encoding for Windows terminals (pytest-safe)
if "pytest" not in sys.modules and hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

CURRENT_DIR = Path(__file__).resolve().parent
if str(CURRENT_DIR) not in sys.path:
    sys.path.insert(0, str(CURRENT_DIR))

try:
    from spark_session import get_project_root, get_spark_session, wait_for_webui
except ImportError:
    from code.lakehouse.spark_session import get_project_root, get_spark_session, wait_for_webui

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("AirQualityLakehouse.StreamingIngest")

# Explicit schema matching Bronze CEM station telemetry (required by Spark File-Stream Source)
CEM_STREAM_SCHEMA = StructType(
    [
        StructField("province_id", StringType(), True),
        StructField("province_name", StringType(), True),
        StructField("station_id", StringType(), True),
        StructField("station_code", StringType(), True),
        StructField("station_name", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("datetime", StringType(), True),
        StructField("pm25", DoubleType(), True),
        StructField("aqi", DoubleType(), True),
        StructField("pm10", DoubleType(), True),
    ]
)

DEFAULT_WATERMARK_DELAY = "6 hours"
DEFAULT_WINDOW_DURATION = "1 hour"


def build_streaming_aggregation(
    raw_stream: DataFrame,
    watermark_delay: str = DEFAULT_WATERMARK_DELAY,
    window_duration: str = DEFAULT_WINDOW_DURATION,
) -> DataFrame:
    """Applies physical validation, Event-Time Watermarking, and 1-hour province aggregation.

    Parameters
    ----------
    raw_stream : DataFrame
        Streaming DataFrame read from CSV File-Stream Source with `CEM_STREAM_SCHEMA`.
    watermark_delay : str
        Late-arrival tolerance for Spark Event-Time Watermark (e.g. '6 hours').
    window_duration : str
        Tumbling event-time aggregation window (e.g. '1 hour').

    Returns
    -------
    DataFrame
        Streaming DataFrame ready for `outputMode("append")` Parquet sink.
    """
    from spark_preprocess_tedp import ipm25_to_ugm3_expr

    cleaned = (
        raw_stream
        .withColumn("event_time", F.to_timestamp(F.col("datetime")))
        .filter(
            F.col("event_time").isNotNull()
            & F.col("province_name").isNotNull()
            & F.col("station_code").isNotNull()
            & (F.col("pm25").isNotNull())
            & (F.col("pm25") >= 0.0)
            & (F.col("pm25") <= 1000.0)
        )
        .withColumn("pm25", ipm25_to_ugm3_expr("pm25"))
        .withColumn(
            "pm10",
            F.when((F.col("pm10") >= 0.0) & (F.col("pm10") <= 2000.0), F.col("pm10")),
        )
        .withColumn(
            "aqi",
            F.when((F.col("aqi") >= 0.0) & (F.col("aqi") <= 500.0), F.col("aqi")),
        )
    )

    # SPARK-40925 (Spark 3.4+): Watermark-bounded deduplication + 1h province aggregation in append mode
    aggregated = (
        cleaned
        .withWatermark("event_time", watermark_delay)
        .dropDuplicates(["station_code", "event_time"])
        .groupBy(
            F.window(F.col("event_time"), window_duration).alias("time_window"),
            F.col("province_name"),
        )
        .agg(
            F.avg("pm25").alias("pm25_mean"),
            F.max("pm25").alias("pm25_max"),
            F.avg("pm10").alias("pm10_mean"),
            F.avg("aqi").alias("aqi_mean"),
            F.count("*").alias("record_count"),
            F.approx_count_distinct("station_code").alias("active_stations"),
        )
        .select(
            F.col("province_name"),
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            F.round(F.col("pm25_mean"), 4).alias("pm25_mean"),
            F.round(F.col("pm25_max"), 4).alias("pm25_max"),
            F.round(F.col("pm10_mean"), 4).alias("pm10_mean"),
            F.round(F.col("aqi_mean"), 4).alias("aqi_mean"),
            F.col("record_count").cast("long").alias("record_count"),
            F.col("active_stations").cast("long").alias("active_stations"),
            F.when(F.col("aqi_mean") <= 50, F.lit("Good"))
            .when(F.col("aqi_mean") <= 100, F.lit("Moderate"))
            .when(F.col("aqi_mean") <= 150, F.lit("Unhealthy_Sensitive"))
            .when(F.col("aqi_mean") <= 200, F.lit("Unhealthy"))
            .when(F.col("aqi_mean") <= 300, F.lit("Very_Unhealthy"))
            .otherwise(F.lit("Hazardous"))
            .alias("aqi_category"),
            F.current_timestamp().alias("ingested_at"),
        )
    )
    return aggregated


def create_file_stream_reader(
    spark: SparkSession,
    inbox_dir: Path,
    max_files_per_trigger: int = 4,
) -> DataFrame:
    """Creates a Spark Structured Streaming CSV File-Stream reader."""
    return (
        spark.readStream
        .format("csv")
        .option("header", "true")
        .option("maxFilesPerTrigger", str(max_files_per_trigger))
        .schema(CEM_STREAM_SCHEMA)
        .load(str(inbox_dir))
    )


def _dir_size_bytes(path: Path) -> int:
    """Computes total size in bytes of all files under `path`."""
    if not path.exists():
        return 0
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def run_available_now_microbatch(
    spark: SparkSession,
    inbox_dir: Path,
    output_dir: Path,
    checkpoint_dir: Path,
    watermark_delay: str = DEFAULT_WATERMARK_DELAY,
    window_duration: str = DEFAULT_WINDOW_DURATION,
    query_name: str = "cem_realtime_province_hourly",
) -> List[Dict[str, Any]]:
    """Processes all newly arrived files in `inbox_dir` using `trigger(availableNow=True)`.

    Preserves Watermark and State Store state across invocations via `checkpoint_dir`.
    Returns progress telemetry dicts from `query.recentProgress` (including state memory & dedup metrics).
    """
    raw_stream = create_file_stream_reader(spark, inbox_dir)
    agg_stream = build_streaming_aggregation(
        raw_stream,
        watermark_delay=watermark_delay,
        window_duration=window_duration,
    )

    query = (
        agg_stream.writeStream
        .queryName(query_name)
        .format("delta")
        .outputMode("append")
        .partitionBy("province_name")
        .option("path", str(output_dir))
        .option("checkpointLocation", str(checkpoint_dir))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    ckpt_bytes = _dir_size_bytes(checkpoint_dir)
    progress_list: List[Dict[str, Any]] = []
    for p in query.recentProgress:
        state_ops = p.get("stateOperators") or []
        dropped_late = sum(int(op.get("numRowsDroppedByWatermark", 0)) for op in state_ops)
        state_rows = sum(int(op.get("numRowsTotal", 0)) for op in state_ops)
        mem_used = sum(int(op.get("memoryUsedBytes", 0)) for op in state_ops)
        state_ver_bytes = sum(
            int((op.get("customMetrics") or {}).get("stateOnCurrentVersionSizeBytes", 0))
            for op in state_ops
        )
        dropped_dups = sum(
            int((op.get("customMetrics") or {}).get("numDroppedDuplicateRows", 0))
            for op in state_ops
        )
        progress_list.append(
            {
                "batch_id": int(p.get("batchId", -1)),
                "num_input_rows": int(p.get("numInputRows", 0)),
                "num_output_rows": int((p.get("sink") or {}).get("numOutputRows", 0)),
                "event_time_max": (p.get("eventTime") or {}).get("max"),
                "event_time_watermark": (p.get("eventTime") or {}).get("watermark"),
                "state_rows_total": state_rows,
                "memory_used_bytes": mem_used,
                "state_on_current_version_bytes": state_ver_bytes,
                "rows_dropped_duplicate": dropped_dups,
                "rows_dropped_by_watermark": dropped_late,
                "backfill_reconciliation_required": bool(dropped_late > 0),
                "checkpoint_size_bytes": ckpt_bytes,
            }
        )
    return progress_list


def _write_csv_batch(path: Path, rows: List[Dict[str, Any]]) -> None:
    """Writes a micro-batch CSV file atomically (write temp then rename)."""
    header = [f.name for f in CEM_STREAM_SCHEMA.fields]
    tmp_path = path.with_suffix(".csv.tmp")
    lines = [",".join(header)]
    for row in rows:
        lines.append(",".join(str(row[col]) for col in header))
    tmp_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    tmp_path.replace(path)


def run_demo_simulation(
    spark: SparkSession,
    base_streaming_dir: Path,
    report_path: Optional[Path] = None,
    watermark_delay: str = DEFAULT_WATERMARK_DELAY,
) -> Dict[str, Any]:
    """Runs a deterministic 4-batch simulation proving Watermarking & Late-Data handling.

    Scenario:
    - Batch 1 (08:00..10:00): Initial real-time telemetry for Hà Nội & HCM + 1 invalid negative PM2.5 row.
    - Batch 2 (11:00..15:00): Advances max event_time -> 15:00 (watermark -> 09:00), closing window 08:00.
    - Batch 3 (Late arrivals):
        * Hà Nội @ 10:00 (5h late, within 6h watermark) -> ACCEPTED and merged into 10:00 window!
        * Hà Nội @ 07:00 (8h late, past 6h watermark)  -> DROPPED by Spark Watermark!
    - Batch 4 (22:00): Advances max event_time -> 22:00 (watermark -> 16:00), flushing all remaining windows.
    """
    inbox_dir = base_streaming_dir / "inbox_demo"
    output_dir = base_streaming_dir / "silver_province_realtime"
    checkpoint_dir = base_streaming_dir / "_checkpoints" / "cem_hourly_6h"

    for d in (inbox_dir, output_dir, checkpoint_dir):
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True, exist_ok=True)

    def _row(prov: str, st: str, dt: str, pm25: float, aqi: float, pm10: float) -> Dict[str, Any]:
        return {
            "province_id": "PROV_DEMO",
            "province_name": prov,
            "station_id": f"ST_{st}",
            "station_code": st,
            "station_name": f"{prov} Station {st}",
            "latitude": 21.0285 if prov == "Hà Nội" else 10.7769,
            "longitude": 105.8542 if prov == "Hà Nội" else 106.7009,
            "datetime": dt,
            "pm25": pm25,
            "aqi": aqi,
            "pm10": pm10,
        }

    batches = [
        (
            "batch_01_initial.csv",
            [
                _row("Hà Nội", "HN_01", "2026-06-30 08:00:00", 60.0, 120.0, 80.0),
                _row("Hà Nội", "HN_02", "2026-06-30 08:15:00", 80.0, 140.0, 100.0),
                _row("Hà Nội", "HN_01", "2026-06-30 10:00:00", 50.0, 100.0, 70.0),
                _row("HCM", "HCM_01", "2026-06-30 08:00:00", 25.0, 55.0, 40.0),
                # Physically invalid negative PM2.5 -> must be filtered out before watermark
                _row("HCM", "HCM_BAD", "2026-06-30 08:30:00", -15.0, 10.0, 20.0),
            ],
        ),
        (
            "batch_02_advance_watermark.csv",
            [
                _row("Hà Nội", "HN_01", "2026-06-30 15:00:00", 90.0, 160.0, 110.0),
                _row("HCM", "HCM_01", "2026-06-30 15:00:00", 30.0, 65.0, 45.0),
            ],
        ),
        (
            "batch_03_late_arrivals.csv",
            [
                # Late by 5h (10:00 >= watermark 09:00) -> ACCEPTED into 10:00 window (avg(50, 90) = 70.0)
                _row("Hà Nội", "HN_02", "2026-06-30 10:30:00", 90.0, 160.0, 110.0),
                # Late by 8h (07:00 < watermark 09:00) -> DROPPED by Spark Watermark!
                _row("Hà Nội", "HN_LATE", "2026-06-30 07:00:00", 200.0, 250.0, 260.0),
            ],
        ),
        (
            "batch_04_flush_windows.csv",
            [
                _row("Hà Nội", "HN_01", "2026-06-30 22:00:00", 45.0, 95.0, 65.0),
                _row("HCM", "HCM_01", "2026-06-30 22:00:00", 20.0, 45.0, 35.0),
            ],
        ),
    ]

    all_progress: List[Dict[str, Any]] = []
    for batch_idx, (fname, rows) in enumerate(batches, start=1):
        logger.info(">>> Dropping micro-batch %d/%d: %s (%d rows)", batch_idx, len(batches), fname, len(rows))
        _write_csv_batch(inbox_dir / fname, rows)
        step_progress = run_available_now_microbatch(
            spark=spark,
            inbox_dir=inbox_dir,
            output_dir=output_dir,
            checkpoint_dir=checkpoint_dir,
            watermark_delay=watermark_delay,
        )
        for p in step_progress:
            p["source_file"] = fname
            all_progress.append(p)
            logger.info(
                "    BatchId=%d | in=%d | out=%d | max_event=%s | watermark=%s | state_rows=%d | dropped_late=%d",
                p["batch_id"],
                p["num_input_rows"],
                p["num_output_rows"],
                p["event_time_max"],
                p["event_time_watermark"],
                p["state_rows_total"],
                p["rows_dropped_by_watermark"],
            )

    # Read finalized Delta Lake output for verification summary (format timestamps in Spark UTC)
    result_df = (
        spark.read.format("delta").load(str(output_dir))
        .withColumn("window_start_utc", F.date_format(F.col("window_start"), "yyyy-MM-dd'T'HH:mm:ss"))
        .withColumn("window_end_utc", F.date_format(F.col("window_end"), "yyyy-MM-dd'T'HH:mm:ss"))
        .orderBy("province_name", "window_start")
    )
    final_records = [
        {
            "province_name": r["province_name"],
            "window_start": r["window_start_utc"],
            "window_end": r["window_end_utc"],
            "pm25_mean": float(r["pm25_mean"]),
            "pm25_max": float(r["pm25_max"]),
            "record_count": int(r["record_count"]),
            "active_stations": int(r["active_stations"]),
            "aqi_category": r["aqi_category"],
        }
        for r in result_df.collect()
    ]

    total_dropped = sum(p["rows_dropped_by_watermark"] for p in all_progress)
    total_dups = sum(p.get("rows_dropped_duplicate", 0) for p in all_progress)
    peak_state_mem = max((p.get("memory_used_bytes", 0) for p in all_progress), default=0)
    summary = {
        "mode": "demo",
        "watermark_delay": watermark_delay,
        "window_duration": DEFAULT_WINDOW_DURATION,
        "output_dir": str(output_dir),
        "checkpoint_dir": str(checkpoint_dir),
        "checkpoint_size_bytes": _dir_size_bytes(checkpoint_dir),
        "total_microbatches": len(all_progress),
        "total_rows_dropped_duplicate": total_dups,
        "total_rows_dropped_by_watermark": total_dropped,
        "backfill_reconciliation_required": bool(total_dropped > 0),
        "peak_state_memory_bytes": peak_state_mem,
        "finalized_parquet_windows": len(final_records),
        "batch_progress": all_progress,
        "finalized_records": final_records,
    }

    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        logger.info("Streaming audit report saved to: %s", report_path)

    return summary


def run_streaming_merge_to_silver(
    spark: SparkSession,
    inbox_dir: Path,
    target_silver_dir: Path,
    checkpoint_dir: Path,
    watermark_delay: str = DEFAULT_WATERMARK_DELAY,
    window_duration: str = DEFAULT_WINDOW_DURATION,
    query_name: str = "cem_realtime_merge_silver_delta",
) -> List[Dict[str, Any]]:
    """Unified Batch + Streaming: ACID MERGE INTO a Silver Delta table via `foreachBatch`.

    Upserts finalized 1-hour province windows directly into `target_silver_dir`
    keyed by `(province_name, datetime)` with full Delta `_delta_log` ACID isolation.
    """
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, str(target_silver_dir)):
        raise ValueError(f"Target Silver path is not a Delta Table: {target_silver_dir}")

    raw_stream = create_file_stream_reader(spark, inbox_dir)
    agg_stream = build_streaming_aggregation(
        raw_stream,
        watermark_delay=watermark_delay,
        window_duration=window_duration,
    )

    def _merge_microbatch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            return
        updates = batch_df.select(
            F.col("province_name"),
            F.col("window_start").alias("datetime"),
            F.col("pm25_mean").alias("pm25"),
            F.col("pm10_mean").alias("pm10"),
            F.col("aqi_mean").alias("aqi"),
            F.col("pm25_max").alias("pm25_max"),
            F.col("active_stations").cast("int").alias("n_stations_valid_pm25"),
            F.lit(0).cast("int").alias("is_inserted"),
            F.lit(0).cast("int").alias("pm25_imputed"),
        )
        delta_target = DeltaTable.forPath(spark, str(target_silver_dir))
        (
            delta_target.alias("t")
            .merge(
                updates.alias("s"),
                "t.province_name = s.province_name AND t.datetime = s.datetime",
            )
            .whenMatchedUpdate(
                set={
                    "pm25": "s.pm25",
                    "pm10": "s.pm10",
                    "aqi": "s.aqi",
                    "pm25_max": "s.pm25_max",
                    "n_stations_valid_pm25": "s.n_stations_valid_pm25",
                    "is_inserted": "s.is_inserted",
                    "pm25_imputed": "s.pm25_imputed",
                }
            )
            .whenNotMatchedInsert(
                values={
                    "province_name": "s.province_name",
                    "datetime": "s.datetime",
                    "pm25": "s.pm25",
                    "pm10": "s.pm10",
                    "aqi": "s.aqi",
                    "pm25_max": "s.pm25_max",
                    "n_stations_valid_pm25": "s.n_stations_valid_pm25",
                    "is_inserted": "s.is_inserted",
                    "pm25_imputed": "s.pm25_imputed",
                }
            )
            .execute()
        )
        logger.info("Merged streaming micro-batch %d into Silver Delta table %s", batch_id, target_silver_dir)

    query = (
        agg_stream.writeStream
        .queryName(query_name)
        .outputMode("append")
        .foreachBatch(_merge_microbatch)
        .option("checkpointLocation", str(checkpoint_dir))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    ckpt_bytes = _dir_size_bytes(checkpoint_dir)
    progress_list: List[Dict[str, Any]] = []
    for p in query.recentProgress:
        state_ops = p.get("stateOperators") or []
        dropped_late = sum(int(op.get("numRowsDroppedByWatermark", 0)) for op in state_ops)
        progress_list.append(
            {
                "batch_id": int(p.get("batchId", -1)),
                "num_input_rows": int(p.get("numInputRows", 0)),
                "num_output_rows": int((p.get("sink") or {}).get("numOutputRows", 0)),
                "rows_dropped_by_watermark": dropped_late,
                "checkpoint_size_bytes": ckpt_bytes,
            }
        )
    return progress_list


def run_live_watcher(
    spark: SparkSession,
    inbox_dir: Path,
    output_dir: Path,
    checkpoint_dir: Path,
    watermark_delay: str = DEFAULT_WATERMARK_DELAY,
    trigger_interval: str = "10 seconds",
) -> None:
    """Starts a continuous Structured Streaming query watching `inbox_dir`."""
    inbox_dir.mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

    raw_stream = create_file_stream_reader(spark, inbox_dir)
    agg_stream = build_streaming_aggregation(raw_stream, watermark_delay=watermark_delay)

    logger.info(
        "Starting LIVE Structured Streaming query (inbox=%s, output=%s, watermark=%s, trigger=%s)...",
        inbox_dir,
        output_dir,
        watermark_delay,
        trigger_interval,
    )
    query = (
        agg_stream.writeStream
        .queryName("cem_realtime_province_hourly_live")
        .format("delta")
        .outputMode("append")
        .partitionBy("province_name")
        .option("path", str(output_dir))
        .option("checkpointLocation", str(checkpoint_dir))
        .trigger(processingTime=trigger_interval)
        .start()
    )
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping live streaming query gracefully...")
        query.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Package B: Spark Structured Streaming + 6h Event-Time Watermarking for CEM Telemetry."
    )
    parser.add_argument(
        "--mode",
        type=str,
        default="demo",
        choices=["demo", "live", "available-now", "merge-silver"],
        help="Execution mode: 'demo', 'available-now', 'merge-silver' (ACID MERGE INTO Silver Delta), or 'live'.",
    )
    parser.add_argument(
        "--target-silver",
        type=str,
        default=None,
        help="Target Silver Delta directory for --mode merge-silver (default: lakehouse_storage/silver/tedp_province).",
    )
    parser.add_argument(
        "--watermark",
        type=str,
        default=DEFAULT_WATERMARK_DELAY,
        help="Event-time watermark delay (default: '6 hours').",
    )
    parser.add_argument(
        "--state-store",
        type=str,
        default="hdfs",
        choices=["hdfs", "rocksdb"],
        help="Spark Streaming state store provider: 'hdfs' (default) or 'rocksdb' (for large key cardinality).",
    )
    parser.add_argument(
        "--trigger-interval",
        type=str,
        default="5 minutes",
        help="Micro-batch trigger interval for --mode live (default: '5 minutes', aligned with hourly CEM telemetry).",
    )
    parser.add_argument(
        "--keep-ui",
        action="store_true",
        help="Keep Spark Web UI (port 4040) alive after demo completion for inspection.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    project_root = get_project_root()
    streaming_root = project_root / "lakehouse_storage" / "streaming"
    report_path = project_root / "output" / "streaming_ingest_report.json"

    spark = get_spark_session(
        app_name="AirQualityLakehouse_StructuredStreaming",
        shuffle_partitions=4,
    )
    if args.state_store == "rocksdb":
        spark.conf.set(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
    try:
        if args.mode == "demo":
            summary = run_demo_simulation(
                spark=spark,
                base_streaming_dir=streaming_root,
                report_path=report_path,
                watermark_delay=args.watermark,
            )
            print("\n" + "=" * 78)
            print("PACKAGE B — SPARK STRUCTURED STREAMING + WATERMARK (6H) SUMMARY")
            print("=" * 78)
            print(f"Watermark Delay               : {summary['watermark_delay']}")
            print(f"Total Micro-batches Executed  : {summary['total_microbatches']}")
            print(f"Rows Dropped (Duplicates)     : {summary['total_rows_dropped_duplicate']}")
            print(f"Rows Dropped by Watermark (>6h): {summary['total_rows_dropped_by_watermark']}")
            print(f"Backfill Reconciliation Needed: {summary['backfill_reconciliation_required']}")
            print(f"Peak State Memory (bytes)     : {summary['peak_state_memory_bytes']:,}")
            print(f"Checkpoint Size (bytes)       : {summary['checkpoint_size_bytes']:,}")
            print(f"Finalized Parquet Windows     : {summary['finalized_parquet_windows']}")
            print("-" * 78)
            for rec in summary["finalized_records"]:
                print(
                    f"  {rec['province_name']:<10} | {rec['window_start']} -> {rec['window_end']} | "
                    f"PM2.5={rec['pm25_mean']:6.2f} (max {rec['pm25_max']:6.2f}) | "
                    f"n={rec['record_count']} | stations={rec['active_stations']} | {rec['aqi_category']}"
                )
            print("=" * 78)
            if args.keep_ui:
                wait_for_webui(spark)
        elif args.mode == "available-now":
            inbox_dir = streaming_root / "inbox_live"
            output_dir = streaming_root / "silver_province_realtime_live"
            checkpoint_dir = streaming_root / "_checkpoints" / "cem_hourly_live"
            for d in (inbox_dir, output_dir, checkpoint_dir):
                d.mkdir(parents=True, exist_ok=True)
            progress = run_available_now_microbatch(
                spark=spark,
                inbox_dir=inbox_dir,
                output_dir=output_dir,
                checkpoint_dir=checkpoint_dir,
                watermark_delay=args.watermark,
                query_name="cem_realtime_province_hourly_scheduled",
            )
            dropped_total = sum(p.get("rows_dropped_by_watermark", 0) for p in progress)
            logger.info(
                "Scheduled available-now run completed (%d micro-batches, rows_dropped_by_watermark=%d, backfill_reconciliation_required=%s).",
                len(progress),
                dropped_total,
                bool(dropped_total > 0),
            )
        elif args.mode == "merge-silver":
            inbox_dir = streaming_root / "inbox_live"
            target_silver = Path(args.target_silver) if args.target_silver else (project_root / "lakehouse_storage" / "silver" / "tedp_province")
            checkpoint_dir = streaming_root / "_checkpoints" / "cem_hourly_merge_silver"
            for d in (inbox_dir, checkpoint_dir):
                d.mkdir(parents=True, exist_ok=True)
            progress = run_streaming_merge_to_silver(
                spark=spark,
                inbox_dir=inbox_dir,
                target_silver_dir=target_silver,
                checkpoint_dir=checkpoint_dir,
                watermark_delay=args.watermark,
            )
            logger.info("Unified Streaming ACID MERGE INTO Silver Delta completed (%d micro-batches).", len(progress))
        else:
            run_live_watcher(
                spark=spark,
                inbox_dir=streaming_root / "inbox_live",
                output_dir=streaming_root / "silver_province_realtime_live",
                checkpoint_dir=streaming_root / "_checkpoints" / "cem_hourly_live",
                watermark_delay=args.watermark,
                trigger_interval=args.trigger_interval,
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
