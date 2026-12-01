"""
spark_preprocess_tedp.py
=========================
Bronze to Silver Station-Level Preprocessing Pipeline using Pure PySpark Catalyst Window Functions.

Key Transformation Responsibilities:
1. Enforces static StructType schema for raw Bronze TEDP hourly data (no inferSchema).
2. Cleans timestamps and removes station_id/datetime duplicates.
3. Applies physical validity thresholds based on QCVN 05:2023 (outliers -> null).
4. Performs pure Catalyst Window linear interpolation (limit=3) per station.
5. Flags and imputes remaining gaps (>3h) using station-level median (col_median_filled=1).
6. Generates rich temporal attributes (year, month, day, hour, day_of_week, time_slot, is_weekend).
7. Derives official AQI category labels (TCVN / US EPA).
8. Standardizes province and station names; filters to target 11 monitoring provinces.
9. Writes Snappy-compressed Parquet partitioned by province_name to lakehouse_storage/silver/tedp_station/.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

# Add lakehouse module path
CURRENT_DIR = Path(__file__).resolve().parent
if str(CURRENT_DIR) not in sys.path:
    sys.path.insert(0, str(CURRENT_DIR))

try:
    from spark_session import get_project_root, get_spark_session, wait_for_webui
except ImportError:
    from code.lakehouse.spark_session import get_project_root, get_spark_session, wait_for_webui

logger = logging.getLogger("AirQualityLakehouse.PreprocessTEDP")

# ------------------------------------------------------------------------------
# CONSTANTS & SCHEMAS
# ------------------------------------------------------------------------------
TARGET_PROVINCES: List[str] = [
    "Bắc Ninh",
    "Gia Lai",
    "HCM",
    "Hà Nội",
    "Hưng Yên",
    "Hải Phòng",
    "Lâm Đồng",
    "Ninh Bình",
    "Quảng Ngãi",
    "Tây Ninh",
    "Đà Nẵng",
]

THRESHOLDS = {
    "pm25": (0.0, 500.0),
    "pm10": (0.0, 600.0),
    "aqi": (0.0, 500.0),
}

PHYSICAL_SENSOR_BOUNDS = {
    "pm25": (0.0, 1000.0),
    "pm10": (0.0, 2000.0),
    "aqi": (0.0, 500.0),
}

POLLUTANT_COLS: List[str] = ["pm25", "pm10", "aqi"]

BRONZE_TEDP_SCHEMA = StructType([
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
])


def load_bronze_data(spark: SparkSession, input_path: Path) -> DataFrame:
    """Loads raw Bronze TEDP hourly CSV dataset with explicit StructType schema."""
    logger.info("Loading Bronze TEDP dataset from: %s", input_path)
    if not input_path.exists():
        raise FileNotFoundError(f"Bronze input file not found: {input_path}")

    return (
        spark.read
        .option("header", "true")
        .schema(BRONZE_TEDP_SCHEMA)
        .csv(str(input_path))
    )


def clean_and_filter_qcvn(df: DataFrame) -> DataFrame:
    """Parses timestamps, deduplicates, and filters physical outlier bounds (QCVN 05:2023)."""
    logger.info("Parsing timestamps and deduplicating station records...")
    df_clean = (
        df
        .withColumn("datetime", F.to_timestamp(F.col("datetime"), "yyyy-MM-dd HH:mm:ss"))
        .filter(F.col("datetime").isNotNull())
        .dropDuplicates(["station_id", "datetime"])
    )

    logger.info("Flagging physical/QCVN outliers (0=valid, 1=exceeds_qcvn, 2=sensor_impossible) and applying QCVN bounds...")
    for col, (lo, hi) in THRESHOLDS.items():
        if col in df_clean.columns:
            p_lo, p_hi = PHYSICAL_SENSOR_BOUNDS[col]
            raw_c = F.col(col)
            outlier_flag = (
                F.when(raw_c.isNull() | F.isnan(raw_c), F.lit(0))
                .when((raw_c < p_lo) | (raw_c > p_hi), F.lit(2))
                .when((raw_c < lo) | (raw_c > hi), F.lit(1))
                .otherwise(F.lit(0))
            ).cast(IntegerType())
            df_clean = (
                df_clean
                .withColumn(f"{col}_is_outlier", outlier_flag)
                .withColumn(
                    col,
                    F.when((raw_c >= lo) & (raw_c <= hi), raw_c).otherwise(F.lit(None))
                )
            )

    return df_clean


def ipm25_to_ugm3_expr(col_name: str = "pm25"):
    """Pure Catalyst piecewise-linear inverse VN_AQI conversion (QĐ 1459/QĐ-TCMT).

    Converts sub-index I_PM2.5 (PM205) -> concentration C_PM2.5 (µg/m³):
      - [0, 50]    -> [0, 25]    : I / 50 * 25
      - (50, 100]  -> (25, 50]   : (I - 50) / 50 * 25 + 25
      - (100, 150] -> (50, 80]   : (I - 100) / 50 * 30 + 50
      - (150, 200] -> (80, 150]  : (I - 150) / 50 * 70 + 80
      - (200, 300] -> (150, 250] : (I - 200) / 100 * 100 + 150
      - (300, 400] -> (250, 350] : (I - 300) / 100 * 100 + 250
      - > 400      -> > 350      : (I - 400) / 100 * 150 + 350 (includes linear extrap > 500)
    Preserves NULL/NaN as NULL so downstream interpolation runs on converted µg/m³.
    """
    c = F.col(col_name).cast(DoubleType())
    return (
        F.when(c.isNull() | F.isnan(c), F.lit(None))
        .when(c <= 0.0, F.lit(0.0))
        .when(c <= 50.0, (c / F.lit(50.0)) * F.lit(25.0))
        .when(c <= 100.0, ((c - F.lit(50.0)) / F.lit(50.0)) * F.lit(25.0) + F.lit(25.0))
        .when(c <= 150.0, ((c - F.lit(100.0)) / F.lit(50.0)) * F.lit(30.0) + F.lit(50.0))
        .when(c <= 200.0, ((c - F.lit(150.0)) / F.lit(50.0)) * F.lit(70.0) + F.lit(80.0))
        .when(c <= 300.0, (c - F.lit(200.0)) + F.lit(150.0))
        .when(c <= 400.0, (c - F.lit(300.0)) + F.lit(250.0))
        .otherwise(((c - F.lit(400.0)) / F.lit(100.0)) * F.lit(150.0) + F.lit(350.0))
    ).cast(DoubleType())


def convert_ipm25_to_ugm3(df: DataFrame, col_name: str = "pm25") -> DataFrame:
    """Converts column `pm25` from VN_AQI sub-index I_PM2.5 to concentration µg/m³ (QĐ 1459/QĐ-TCMT).

    Must be invoked AFTER outlier filtering (`clean_and_filter_qcvn`) and BEFORE
    station/province interpolation (`interpolate_and_impute_pollutants`).
    """
    logger.info("Converting %s from VN_AQI sub-index I_PM2.5 -> concentration µg/m³ (QĐ 1459/QĐ-TCMT)...", col_name)
    return df.withColumn(col_name, ipm25_to_ugm3_expr(col_name))


def normalize_province_station_names(df: DataFrame) -> DataFrame:
    """Normalizes province and station names and filters to the 11 target provinces."""
    logger.info("Standardizing province and station naming conventions...")
    # Station name format in TEDP: "Province: Station Detail (KK)"
    prov_extracted = F.trim(F.split(F.col("station_name"), ":").getItem(0))
    short_name_raw = F.trim(F.split(F.col("station_name"), ":").getItem(1))
    short_name = F.trim(F.regexp_replace(short_name_raw, r"\(KK\)", ""))

    df_norm = (
        df
        .withColumn("province_extracted", prov_extracted)
        .withColumn("station_short_name", short_name)
        .withColumn(
            "province_name",
            F.when(
                F.col("province_name").isNull()
                | F.lower(F.col("province_name")).isin(["unknown", ""]),
                prov_extracted,
            ).otherwise(F.col("province_name"))
        )
        .filter(F.col("province_name").isin(TARGET_PROVINCES))
    )

    return df_norm


def interpolate_and_impute_pollutants(
    df: DataFrame,
    imputation_mode: str = "bidirectional",
    max_ffill_hours: int = 3,
) -> DataFrame:
    """Performs Catalyst Window imputation per station (`bidirectional` default or `causal` forward-only).

    - `bidirectional` (default): linear interpolation (limit=3) + station median fill for runs >3h.
    - `causal` (zero lookahead): strictly past-only bounded forward-fill (`<= max_ffill_hours`),
      no reverse window `w_desc` and no global future median leakage.
    """
    mode = (imputation_mode or "bidirectional").strip().lower()
    if mode not in ("bidirectional", "causal"):
        raise ValueError(f"Unsupported imputation_mode={mode!r}; expected 'bidirectional' or 'causal'.")

    w_pre = Window.partitionBy("station_id").orderBy(F.col("datetime").asc()).rowsBetween(Window.unboundedPreceding, -1)

    if mode == "causal":
        logger.info("Executing CAUSAL (forward-only, max_ffill=%dh) station imputation (zero lookahead)...", max_ffill_hours)
        t_cur = F.unix_timestamp(F.col("datetime"))
        max_sec = int(max_ffill_hours) * 3600
        df_proc = df
        for col in POLLUTANT_COLS:
            is_valid = F.col(col).isNotNull() & (~F.isnan(F.col(col)))
            val_clean = F.when(is_valid, F.col(col))
            t_valid = F.when(is_valid, t_cur)
            prev_val = F.last(val_clean, ignorenulls=True).over(w_pre)
            prev_t = F.last(t_valid, ignorenulls=True).over(w_pre)
            causal_val = (
                F.when(is_valid, F.col(col))
                .when(prev_val.isNotNull() & ((t_cur - prev_t) <= F.lit(max_sec)), prev_val)
                .otherwise(F.lit(None))
            )
            imputed_flag = F.when((~is_valid) & causal_val.isNotNull(), F.lit(1)).otherwise(F.lit(0))
            df_proc = (
                df_proc
                .withColumn(f"{col}_imputed", imputed_flag.cast(IntegerType()))
                .withColumn(f"{col}_median_filled", F.lit(0).cast(IntegerType()))
                .withColumn(col, causal_val.cast(DoubleType()))
            )
        return df_proc

    logger.info("Executing pure Catalyst Window linear interpolation (limit=3) and median imputation...")

    # Calculate station medians via aggregation and broadcast join for optimal throughput
    median_aggs = [
        F.expr(f"percentile_approx({c}, 0.5)").alias(f"{c}_st_median")
        for c in POLLUTANT_COLS
    ]
    station_medians_df = df.groupBy("station_id").agg(*median_aggs)

    df_proc = df.join(F.broadcast(station_medians_df), on="station_id", how="left")

    w_station = Window.partitionBy("station_id").orderBy(F.col("datetime").asc())
    w_desc = Window.partitionBy("station_id").orderBy(F.col("datetime").desc()).rowsBetween(Window.unboundedPreceding, -1)

    df_proc = df_proc.withColumn("row_idx", F.row_number().over(w_station))

    for col in POLLUTANT_COLS:
        is_valid = F.col(col).isNotNull() & (~F.isnan(F.col(col)))
        imputed_flag = F.when(~is_valid, F.lit(1)).otherwise(F.lit(0))

        # Anchor tracking
        val_clean = F.when(is_valid, F.col(col)).otherwise(F.lit(None))
        valid_idx = F.when(is_valid, F.col("row_idx")).otherwise(F.lit(None))

        prev_idx = F.last(valid_idx, ignorenulls=True).over(w_pre)
        prev_val = F.last(val_clean, ignorenulls=True).over(w_pre)
        next_idx = F.last(valid_idx, ignorenulls=True).over(w_desc)
        next_val = F.last(val_clean, ignorenulls=True).over(w_desc)

        offset = F.col("row_idx") - prev_idx
        delta = next_idx - prev_idx

        # Linear interpolation with limit=3 (matches pandas interpolate(method='linear', limit=3))
        interp_expr = (
            F.when(is_valid, F.col(col))
            .when(
                prev_val.isNotNull() & next_val.isNotNull() & (offset <= 3),
                prev_val + (next_val - prev_val) * (offset / delta)
            )
            .when(
                prev_val.isNotNull() & next_val.isNull() & (offset <= 3),
                prev_val
            )
            .otherwise(F.lit(None))
        )

        median_flag = F.when((~is_valid) & interp_expr.isNull(), F.lit(1)).otherwise(F.lit(0))
        st_median_col = F.col(f"{col}_st_median")
        final_val = F.coalesce(interp_expr, st_median_col)

        df_proc = (
            df_proc
            .withColumn(f"{col}_imputed", imputed_flag.cast(IntegerType()))
            .withColumn(f"{col}_median_filled", median_flag.cast(IntegerType()))
            .withColumn(col, final_val.cast(DoubleType()))
            .drop(f"{col}_st_median")
        )

    return df_proc.drop("row_idx")


def derive_temporal_features_and_aqi(df: DataFrame) -> DataFrame:
    """Generates temporal features and AQI category classification."""
    logger.info("Deriving temporal calendar features and AQI categorization...")

    day_of_week_expr = (F.dayofweek(F.col("datetime")) + 5) % 7
    hour_col = F.hour(F.col("datetime"))

    time_slot_expr = (
        F.when(hour_col < 6, F.lit("night (0-6h)"))
        .when(hour_col < 12, F.lit("morning (6-12h)"))
        .when(hour_col < 18, F.lit("afternoon (12-18h)"))
        .otherwise(F.lit("evening (18-24h)"))
    )

    # AQI category (TCVN / US EPA); guard NULL AQI in causal mode so it does not fall through to Nguy hiem
    aqi_cat_expr = (
        F.when(F.col("aqi").isNull() | F.isnan(F.col("aqi")), F.lit(None))
        .when(F.col("aqi") <= 50.0, F.lit("Tot"))
        .when(F.col("aqi") <= 100.0, F.lit("Trung binh"))
        .when(F.col("aqi") <= 150.0, F.lit("Kem"))
        .when(F.col("aqi") <= 200.0, F.lit("Xau"))
        .when(F.col("aqi") <= 300.0, F.lit("Rat xau"))
        .otherwise(F.lit("Nguy hiem"))
    )

    df_featured = (
        df
        .withColumn("year", F.year(F.col("datetime")).cast(IntegerType()))
        .withColumn("month", F.month(F.col("datetime")).cast(IntegerType()))
        .withColumn("day", F.dayofmonth(F.col("datetime")).cast(IntegerType()))
        .withColumn("hour", hour_col.cast(IntegerType()))
        .withColumn("day_of_week", day_of_week_expr.cast(IntegerType()))
        .withColumn("day_name", F.date_format(F.col("datetime"), "EEEE"))
        .withColumn("is_weekend", F.when(day_of_week_expr >= 5, F.lit(1)).otherwise(F.lit(0)).cast(IntegerType()))
        .withColumn("date", F.date_format(F.col("datetime"), "yyyy-MM-dd"))
        .withColumn("time_slot", time_slot_expr)
        .withColumn("aqi_category", aqi_cat_expr)
    )

    final_columns = [
        "province_id", "province_name", "station_id", "station_code", "station_name",
        "latitude", "longitude", "datetime",
        "pm25", "aqi", "pm10",
        "pm25_is_outlier", "pm10_is_outlier", "aqi_is_outlier",
        "pm25_imputed", "pm25_median_filled",
        "pm10_imputed", "pm10_median_filled",
        "aqi_imputed", "aqi_median_filled",
        "year", "month", "day", "hour", "day_of_week", "day_name", "is_weekend",
        "date", "time_slot", "aqi_category",
        "province_extracted", "station_short_name",
    ]

    return df_featured.select(final_columns)


def purge_output_directory(target_dir: Path) -> None:
    """Safely and deterministically purges target directory prior to writing partitioned Parquet.

    Prevents cross-platform partition collisions (%20 vs literal space) and
    stale partition accumulation across Windows host and Linux Docker container.
    """
    target_path = Path(target_dir)
    if not target_path.exists():
        return

    logger.info("Purging target directory prior to write: %s", target_path)
    import os
    import shutil
    import stat
    import time

    def _handle_readonly(func, path, exc_info):
        try:
            os.chmod(path, stat.S_IWRITE)
            func(path)
        except Exception as err:
            logger.warning("Failed to reset permissions on %s: %s", path, err)

    for attempt in range(3):
        try:
            shutil.rmtree(str(target_path), onerror=_handle_readonly)
            logger.info("Successfully purged directory: %s", target_path)
            return
        except Exception as exc:
            logger.warning("Purge attempt %d for %s failed: %s", attempt + 1, target_path, exc)
            time.sleep(0.5)

    if target_path.exists():
        raise RuntimeError(f"Failed to cleanly purge target directory: {target_path}")


def process_station_silver(
    spark: SparkSession,
    input_file: Optional[Path] = None,
    output_dir: Optional[Path] = None,
    bronze_path: Optional[Path] = None,
    imputation_mode: Optional[str] = None,
    max_ffill_hours: int = 3,
) -> DataFrame:
    """Executes the end-to-end station-level Bronze to Silver pipeline."""
    import os
    src_file = input_file or bronze_path
    if src_file is None or output_dir is None:
        raise ValueError("input_file (or bronze_path) and output_dir must be provided")
    resolved_mode = (imputation_mode or os.getenv("SILVER_IMPUTATION_MODE", "bidirectional")).strip().lower()
    df_raw = load_bronze_data(spark, src_file)
    df_cleaned = clean_and_filter_qcvn(df_raw)
    df_converted = convert_ipm25_to_ugm3(df_cleaned)
    df_norm = normalize_province_station_names(df_converted)
    df_interp = interpolate_and_impute_pollutants(
        df_norm, imputation_mode=resolved_mode, max_ffill_hours=max_ffill_hours
    )
    df_final = derive_temporal_features_and_aqi(df_interp)

    purge_output_directory(output_dir)

    logger.info("Writing Silver station Delta table to: %s (partitioned by province_name)", output_dir)
    (
        df_final.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("province_name")
        .save(str(output_dir))
    )
    logger.info("Silver station Delta preprocessing successfully completed.")
    return df_final


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PySpark Station-Level Bronze to Silver Preprocessing")
    parser.add_argument("--input", type=str, default=None, help="Path to bronze tedp_aqi_pm25_hourly.csv")
    parser.add_argument("--output", type=str, default=None, help="Output path for silver tedp_station")
    parser.add_argument("--keep-ui", action="store_true", help="Hold Spark Web UI open after execution")
    parser.add_argument("--keep-ui-seconds", type=int, default=0, help="Hold Spark Web UI open for specified seconds")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    root = get_project_root()

    input_file = Path(args.input) if args.input else root / "lakehouse_storage" / "bronze" / "tedp_aqi_pm25_hourly.csv"
    output_dir = Path(args.output) if args.output else root / "lakehouse_storage" / "silver" / "tedp_station"

    spark = get_spark_session(
        app_name="PreprocessTEDPStation",
        keep_ui=args.keep_ui,
    )

    try:
        process_station_silver(spark, input_file, output_dir)
    finally:
        if args.keep_ui:
            wait_for_webui(spark, keep_ui_seconds=args.keep_ui_seconds)
        spark.stop()


if __name__ == "__main__":
    main()
