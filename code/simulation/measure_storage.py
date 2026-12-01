"""Measure CSV full scans and partitioned Delta Lake reads on the profile's selected provinces.

The 10x and 50x datasets physically replicate the observed Silver Delta records.
Every latency, storage footprint (including `_delta_log/`), and scanned-bytes metric
is measured by running real Apache Spark 3.5.1 + Delta Lake 3.2.0 queries.
"""
from __future__ import annotations

import argparse
import csv
import shutil
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[2]
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
sys.path.insert(0, str(ROOT / "code/lakehouse"))
OUT = ROOT / "output/cloudsim_benchmark"


def profile_provinces(path: Path) -> list[str]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    provinces = [r["province_name"] for r in rows if r.get("task_stage") == "MAP_DATA_PREP"]
    if not provinces or len(set(provinces)) != len(provinces):
        raise ValueError("A measured multi-province workload profile is required")
    if "Hà Nội" not in provinces:
        raise ValueError("Storage benchmark requires Hà Nội as its representative query province")
    return provinces


def benchmark_spark_csv(spark, csv_path: Path, expected_rows: int,
                        target_province: str, expected_target_rows: int) -> dict:
    """Measure the full CSV scan with the same PySpark engine as Gold ETL."""
    from pyspark.sql import functions as F

    data = spark.read.option("header", "true").csv(str(csv_path))
    start = time.perf_counter()
    aggregated = (data.withColumn("pm25", F.col("pm25").cast("double"))
                  .filter(F.col("pm25").isNotNull() & (F.col("pm25") >= 0))
                  .groupBy("province_name")
                  .agg(F.count("*").alias("row_count"), F.avg("pm25").alias("mean_pm25")))
    counts = aggregated.collect()
    etl_sec = time.perf_counter() - start
    if sum(row.row_count for row in counts) != expected_rows:
        raise ValueError("Spark CSV scan did not cover every measured Silver row")
    start = time.perf_counter()
    province_count = data.filter(F.col("province_name") == target_province).count()
    query_ms = (time.perf_counter() - start) * 1000.0
    if province_count != expected_target_rows:
        raise ValueError(f"Spark CSV query found an unexpected {target_province} row count")
    size_mb = csv_path.stat().st_size / 1e6
    return {"storage_size_mb": round(size_mb, 2),
            "etl_runtime_sec": round(etl_sec, 4),
            "query_1prov_latency_ms": round(query_ms, 2),
            "bytes_scanned_mb": round(size_mb, 2)}


def benchmark_spark_delta(spark, delta_dir: Path, expected_rows: int,
                          target_province: str, expected_target_rows: int) -> dict:
    """Measure full Delta Lake ETL aggregation and single-province Partition Pruning query."""
    from pyspark.sql import functions as F
    from delta_io import active_parquet_files, active_table_size_bytes

    data = spark.read.format("delta").load(str(delta_dir))
    start = time.perf_counter()
    aggregated = (data.withColumn("pm25", F.col("pm25").cast("double"))
                  .filter(F.col("pm25").isNotNull() & (F.col("pm25") >= 0))
                  .groupBy("province_name")
                  .agg(F.count("*").alias("row_count"), F.avg("pm25").alias("mean_pm25")))
    counts = aggregated.collect()
    etl_sec = time.perf_counter() - start
    if sum(row.row_count for row in counts) != expected_rows:
        raise ValueError(f"Spark Delta scan got {sum(r.row_count for r in counts)} != {expected_rows}")

    start = time.perf_counter()
    province_count = data.filter(F.col("province_name") == target_province).count()
    query_ms = (time.perf_counter() - start) * 1000.0
    if province_count != expected_target_rows:
        raise ValueError(f"Spark Delta query found {province_count} != {expected_target_rows} for {target_province}")

    size_mb = active_table_size_bytes(delta_dir, include_log=True) / 1e6
    # Scanned bytes = active Parquet files inside target province + _delta_log JSON metadata
    target_bytes = 0
    for f in active_parquet_files(delta_dir):
        if any(p.name.startswith("province_name=") and unquote(p.name.split("=", 1)[1]) == target_province for p in f.parents):
            target_bytes += f.stat().st_size
    log_dir = delta_dir / "_delta_log"
    if log_dir.is_dir():
        target_bytes += sum(f.stat().st_size for f in log_dir.rglob("*") if f.is_file() and not f.name.endswith(".crc"))

    return {"storage_size_mb": round(size_mb, 2),
            "etl_runtime_sec": round(etl_sec, 4),
            "query_1prov_latency_ms": round(query_ms, 2),
            "bytes_scanned_mb": round(target_bytes / 1e6, 2)}


def replicate_delta_dataset(spark, src_delta_dir: Path, dst_delta_dir: Path, factor: int) -> None:
    """Physically replicate a Delta Lake table `factor` times as independent chronological blocks.

    Partitioning by `(province_name, _rep_id)` before dropping `_rep_id` prevents adjacent
    identical rows from triggering artificial Parquet RLE collapse, preserving realistic
    per-file Snappy compression ratios (~7x vs CSV) across 10x and 50x scales.
    """
    from pyspark.sql import functions as F

    if dst_delta_dir.exists():
        shutil.rmtree(dst_delta_dir)
    df_1x = spark.read.format("delta").load(str(src_delta_dir))
    df_rep = (
        df_1x
        .withColumn("_rep_id", F.explode(F.sequence(F.lit(1), F.lit(factor))))
        .repartition(factor, "province_name", "_rep_id")
        .sortWithinPartitions("province_name", "datetime")
        .drop("_rep_id")
    )
    (
        df_rep.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("province_name")
        .save(str(dst_delta_dir))
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, default=OUT / "workload_profile.csv")
    parser.add_argument("--output", type=Path, default=OUT / "storage_benchmark.csv")
    args = parser.parse_args()
    provinces = profile_provinces(args.profile)
    target_province = "Hà Nội"

    from spark_session import get_spark_session
    from delta_io import read_lakehouse_pandas
    from benchmark_spark_vs_pandas import replicate_csv_dataset

    source = ROOT / "lakehouse_storage/silver/tedp_province"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    spark = get_spark_session(app_name="Province_Storage_Benchmark_Delta",
                              driver_memory="5g", shuffle_partitions="16")
    try:
        with tempfile.TemporaryDirectory(prefix="storage_", dir=args.output.parent) as temp:
            temp = Path(temp)
            base_csv = temp / "csv_1x.csv"
            frame = read_lakehouse_pandas(source, filters=[("province_name", "in", provinces)])
            expected_1x = len(frame)
            if expected_1x == 0 or frame.province_name.nunique() != len(provinces):
                raise ValueError(f"Selected Silver Delta table does not contain {len(provinces)} populated provinces")
            target_1x = int((frame.province_name == target_province).sum())
            frame.to_csv(base_csv, index=False)
            del frame

            # Warm up Delta Catalyst query execution once before timed runs
            _ = spark.read.format("delta").load(str(source)).count()

            for label, factor in (("1x", 1), ("10x", 10), ("50x", 50)):
                delta_path = source if factor == 1 else temp / f"delta_{label}"
                csv_path = base_csv if factor == 1 else temp / f"csv_{label}.csv"
                if factor != 1:
                    replicate_delta_dataset(spark, source, delta_path, factor)
                    replicate_csv_dataset(base_csv, csv_path, factor)
                expected = expected_1x * factor
                measured = {
                    "Delta Lake": benchmark_spark_delta(spark, delta_path, expected, target_province, target_1x * factor),
                    "CSV": benchmark_spark_csv(spark, csv_path, expected, target_province, target_1x * factor),
                }
                for fmt, metrics in measured.items():
                    rows.append({
                        "scale": label, "engine": "Spark",
                        "format": fmt, "row_count": expected,
                        "storage_size_mb": metrics["storage_size_mb"],
                        "etl_runtime_sec": metrics["etl_runtime_sec"],
                        "query_1prov_latency_ms": metrics["query_1prov_latency_ms"],
                        "bytes_scanned_mb": metrics["bytes_scanned_mb"],
                        "measurement_source": "measured",
                        "query_province": target_province,
                        "selected_provinces": "|".join(provinces),
                    })
                print(
                    f"{label}: {expected:,} rows | Delta={measured['Delta Lake']['storage_size_mb']} MB "
                    f"({measured['Delta Lake']['query_1prov_latency_ms']} ms) vs "
                    f"CSV={measured['CSV']['storage_size_mb']} MB ({measured['CSV']['query_1prov_latency_ms']} ms)",
                    flush=True,
                )
                if factor != 1:
                    shutil.rmtree(delta_path)
                    csv_path.unlink()
    finally:
        spark.stop()

    for target_csv in (args.output, OUT / "spark_storage_benchmark.csv"):
        with target_csv.open("w", newline="", encoding="utf-8-sig") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    print(args.output)


if __name__ == "__main__":
    main()
