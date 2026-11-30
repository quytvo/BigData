"""
spark_feature_engineering.py
============================
Silver to Gold 58 Atmospheric Features Pipeline (49 Canonical + 9 Precomputed) using Pure PySpark Catalyst Window Functions.

Key Transformation Responsibilities:
1. Reads Silver TEDP and Weather Parquet datasets with static schemas (no inferSchema).
2. Performs deterministic inner join on ['province_name', 'datetime'].
3. Computes 49 canonical + 9 precomputed Gold features + target label y + target_time using 100% pure Spark SQL
   and Catalyst Window functions (ZERO Python @udf, ZERO applyInPandas, ZERO toPandas).
4. Drops exactly 48 boundary rows per province (24h lookback and 24h lookahead; pm25_lag48 preserves NULL for first 24 Gold hours/province).
5. Supports optional cutoff target date filtering.
6. Enforces static 70-column StructType schema for the Gold feature table.
7. Purges output directory with purge_output_directory() before writing Parquet.
8. Writes partitioned & sorted Snappy Parquet to lakehouse_storage/gold/global_ann_features/ with in-flight Observation DQ metrics.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import shutil
import stat
import sys
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

if "pytest" not in sys.modules and hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

from pyspark.sql import DataFrame, Observation, SparkSession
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
    from spark_session import (
        get_project_root,
        get_spark_session,
        serialize_observation_metrics,
        wait_for_webui,
    )
except ImportError:
    from code.lakehouse.spark_session import (
        get_project_root,
        get_spark_session,
        serialize_observation_metrics,
        wait_for_webui,
    )

logger = logging.getLogger("AirQualityLakehouse.GoldFeatureEngineering")

# ------------------------------------------------------------------------------
# CONSTANTS & METADATA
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

# Canonical 11 Station Identifiers matching model weights & province nodes
CANONICAL_STATION_IDS: List[str] = [
    "28429342215451431160939106654",       # Bắc Ninh
    "28429342215451431160939106668",       # Gia Lai
    "28429342215451431160939106697_hcm",   # HCM
    "28429342215451431160939106671",       # Hà Nội
    "28429342215451431160939106677",       # Hưng Yên
    "28429342215451431160939106674",       # Hải Phòng
    "28429342215451431160939106682",       # Lâm Đồng
    "28429342215451431160939106688",       # Ninh Bình
    "28429342215451431160939106694",       # Quảng Ngãi
    "28429342215451431160939106700",       # Tây Ninh
    "28429342215451431160939106662",       # Đà Nẵng
]

# Canonical Station Metadata mapping: station_id -> (province_name, station_idx)
STATION_METADATA_MAPPING: List[Tuple[str, str, int]] = [
    ("28429342215451431160939106654", "Bắc Ninh", 0),
    ("28429342215451431160939106668", "Gia Lai", 1),
    ("28429342215451431160939106697_hcm", "HCM", 2),
    ("28429342215451431160939106671", "Hà Nội", 3),
    ("28429342215451431160939106677", "Hưng Yên", 4),
    ("28429342215451431160939106674", "Hải Phòng", 5),
    ("28429342215451431160939106682", "Lâm Đồng", 6),
    ("28429342215451431160939106688", "Ninh Bình", 7),
    ("28429342215451431160939106694", "Quảng Ngãi", 8),
    ("28429342215451431160939106700", "Tây Ninh", 9),
    ("28429342215451431160939106662", "Đà Nẵng", 10),
]

# Spatial coordinate bounding box for normalization to [-1.0, 1.0]
LAT_MIN = 10.5391
LAT_MAX = 21.301503
LON_MIN = 105.81825
LON_MAX = 109.2198

# Raw atmospheric weather variables from Open-Meteo
WEATHER_COLS: List[str] = [
    "temperature_2m",
    "relative_humidity_2m",
    "dew_point_2m",
    "surface_pressure",
    "precipitation",
    "wind_speed_10m",
    "wind_direction_10m",
    "boundary_layer_height",
]

# Canonical 49 Atmospheric Features as defined in train_global_ann.py
CANONICAL_49_FEATURES: List[str] = [
    # 1. PM2.5 Lags (6)
    "pm25_lag0", "pm25_lag1", "pm25_lag3", "pm25_lag6", "pm25_lag12", "pm25_lag24",
    # 2. Rolling Averages (2)
    "pm25_roll6", "pm25_roll24",
    # 3. PM2.5 Dynamics (3)
    "pm25_diff_1h", "pm25_diff_24h", "pm25_std24",
    # 4. Co-pollutants (2)
    "pm10_lag0", "aqi_lag0",
    # 5. Raw Weather (8)
    "temperature_2m", "relative_humidity_2m", "dew_point_2m", "surface_pressure",
    "precipitation", "wind_speed_10m", "wind_direction_10m", "boundary_layer_height",
    # 6. Thermodynamic Derived (8)
    "wind_dir_sin", "wind_dir_cos", "dew_point_deficit", "ventilation_coef",
    "temp_diff_24h", "pressure_diff_24h", "pblh_diff_24h", "precip_sum_24h",
    # 7. Time Targets (2)
    "hour", "day_of_week",
    # 8. Cyclic Time (4)
    "hour_sin", "hour_cos", "dow_sin", "dow_cos",
    # 9. Spatial Coordinates (2)
    "latitude_norm", "longitude_norm",
    # 10. Binary Indicator (1)
    "is_weekend",
    # 11. One-Hot Station Identifiers (11)
    "station_id_28429342215451431160939106654",
    "station_id_28429342215451431160939106668",
    "station_id_28429342215451431160939106697_hcm",
    "station_id_28429342215451431160939106671",
    "station_id_28429342215451431160939106677",
    "station_id_28429342215451431160939106674",
    "station_id_28429342215451431160939106682",
    "station_id_28429342215451431160939106688",
    "station_id_28429342215451431160939106694",
    "station_id_28429342215451431160939106700",
    "station_id_28429342215451431160939106662",
]

# 9 Precomputed Gold Trajectory, Lag-48 & Seasonal Features (Package A)
GOLD_EXTRA_9_FEATURES: List[str] = [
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

# Static StructType Schema for the Gold feature table (70 columns total)
GOLD_FEATURE_SCHEMA = StructType([
    # Identifiers & Metadata (10)
    StructField("station_id", StringType(), False),
    StructField("station_code", StringType(), False),
    StructField("station_name", StringType(), False),
    StructField("province_id", StringType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
    StructField("origin_time", TimestampType(), False),
    StructField("target_time", TimestampType(), False),
    StructField("datetime", TimestampType(), False),
    StructField("station_idx", IntegerType(), False),
    # Target label (1)
    StructField("y", DoubleType(), False),
    # 49 canonical atmospheric features
    *[StructField(f, DoubleType(), False) for f in CANONICAL_49_FEATURES],
    # 9 precomputed trajectory, lag-48 & seasonal features (pm25_lag48 nullable on first 24h/province)
    *[
        StructField(f, DoubleType(), f == "pm25_lag48")
        for f in GOLD_EXTRA_9_FEATURES
    ],
    # Partition column (1)
    StructField("province_name", StringType(), False),
])


# ------------------------------------------------------------------------------
# DIRECTORY MANAGEMENT
# ------------------------------------------------------------------------------
def purge_output_directory(target_dir: Path) -> None:
    """Safely and deterministically purges target directory prior to writing partitioned Parquet.

    Prevents cross-platform partition collisions (%20 vs literal space) and
    stale partition accumulation across Windows host and Linux Docker container.
    """
    target_path = Path(target_dir)
    if not target_path.exists():
        return

    logger.info("Purging target directory prior to write: %s", target_path)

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


# ------------------------------------------------------------------------------
# PURE PYSPARK FEATURE ENGINEERING LOGIC
# ------------------------------------------------------------------------------
def build_gold_features_dataframe(
    spark: SparkSession,
    silver_tedp_dir: Path,
    silver_weather_dir: Path,
    cutoff_target_date: Optional[str] = None,
    province_name: Optional[str] = None,
    min_silver_datetime: Optional[str] = None,
    max_silver_datetime: Optional[str] = None,
) -> DataFrame:
    """Executes pure PySpark Catalyst Window transformations to produce the 58 Gold features (49 canonical + 9 precomputed).

    Parameters
    ----------
    spark : SparkSession
        Active configured SparkSession.
    silver_tedp_dir : Path
        Directory of Silver TEDP province table.
    silver_weather_dir : Path
        Directory of Silver Weather province table.
    cutoff_target_date : Optional[str]
        Optional cutoff date timestamp (e.g. '2026-06-29 23:00:00').

    Returns
    -------
    DataFrame
        Transformed Gold features DataFrame with 49 canonical + 9 precomputed features + label y (70 cols).
    """
    logger.info("Loading Silver TEDP province dataset from: %s", silver_tedp_dir)
    df_tedp = spark.read.parquet(str(silver_tedp_dir))

    logger.info("Loading Silver Weather province dataset from: %s", silver_weather_dir)
    df_wea = spark.read.parquet(str(silver_weather_dir))
    if province_name is not None:
        # Apply partition pruning before the join and window calculations.
        df_tedp = df_tedp.filter(F.col("province_name") == province_name)
        df_wea = df_wea.filter(F.col("province_name") == province_name)
    if min_silver_datetime is not None:
        t_lo = F.to_timestamp(F.lit(min_silver_datetime))
        df_tedp = df_tedp.filter(F.col("datetime") >= t_lo)
        df_wea = df_wea.filter(F.col("datetime") >= t_lo)
    if max_silver_datetime is not None:
        t_hi = F.to_timestamp(F.lit(max_silver_datetime))
        df_tedp = df_tedp.filter(F.col("datetime") <= t_hi)
        df_wea = df_wea.filter(F.col("datetime") <= t_hi)

    # Aliasing weather columns to cur_* to prevent name collision with future weather features
    df_wea_sub = df_wea.select(
        "province_name",
        "datetime",
        *[F.col(c).alias(f"cur_{c}") for c in WEATHER_COLS],
    )

    # Deterministic join on ['province_name', 'datetime']
    df_joined = df_tedp.select(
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
    ).join(df_wea_sub, on=["province_name", "datetime"], how="inner")

    # Define Catalyst Window specifications partitioned by province_name
    w_order = Window.partitionBy("province_name").orderBy("datetime")
    w_roll6 = Window.partitionBy("province_name").orderBy("datetime").rowsBetween(-5, 0)
    w_roll24 = Window.partitionBy("province_name").orderBy("datetime").rowsBetween(-23, 0)
    w_fwd24 = Window.partitionBy("province_name").orderBy("datetime").rowsBetween(1, 24)

    # 1. Base transformations, Lags (incl. pm25_lag48 before boundary trim), Rolling & Leads
    df_stage1 = df_joined.select(
        "station_id",
        "station_code",
        "station_name",
        "province_id",
        "province_name",
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.col("datetime").alias("origin_time"),
        F.col("datetime").alias("datetime"),
        F.lead("datetime", 24).over(w_order).alias("target_time"),
        F.lead("pm25", 24).over(w_order).cast("double").alias("y"),

        # 1.1 PM2.5 Lags (6 canonical + pm25_lag48 precomputed before 24h trim)
        F.col("pm25").cast("double").alias("pm25_lag0"),
        F.lag("pm25", 1).over(w_order).cast("double").alias("pm25_lag1"),
        F.lag("pm25", 3).over(w_order).cast("double").alias("pm25_lag3"),
        F.lag("pm25", 6).over(w_order).cast("double").alias("pm25_lag6"),
        F.lag("pm25", 12).over(w_order).cast("double").alias("pm25_lag12"),
        F.lag("pm25", 24).over(w_order).cast("double").alias("pm25_lag24"),
        F.lag("pm25", 48).over(w_order).cast("double").alias("pm25_lag48"),

        # 1.2 Rolling Averages (2) - min_periods guard
        F.when(
            F.count("pm25").over(w_roll6) == 6,
            F.avg("pm25").over(w_roll6)
        ).otherwise(F.lit(None)).cast("double").alias("pm25_roll6"),

        F.when(
            F.count("pm25").over(w_roll24) == 24,
            F.avg("pm25").over(w_roll24)
        ).otherwise(F.lit(None)).cast("double").alias("pm25_roll24"),

        # 1.3 PM2.5 Dynamics (3)
        (F.col("pm25") - F.lag("pm25", 1).over(w_order)).cast("double").alias("pm25_diff_1h"),
        (F.col("pm25") - F.lag("pm25", 24).over(w_order)).cast("double").alias("pm25_diff_24h"),
        F.when(
            F.count("pm25").over(w_roll24) == 24,
            F.coalesce(F.stddev_samp("pm25").over(w_roll24), F.lit(0.0))
        ).otherwise(F.lit(None)).cast("double").alias("pm25_std24"),

        # 1.4 Co-pollutants (2)
        F.col("pm10").cast("double").alias("pm10_lag0"),
        F.col("aqi").cast("double").alias("aqi_lag0"),

        # 1.5 Future Weather at target time t+24h (8)
        F.lead("cur_temperature_2m", 24).over(w_order).cast("double").alias("temperature_2m"),
        F.lead("cur_relative_humidity_2m", 24).over(w_order).cast("double").alias("relative_humidity_2m"),
        F.lead("cur_dew_point_2m", 24).over(w_order).cast("double").alias("dew_point_2m"),
        F.lead("cur_surface_pressure", 24).over(w_order).cast("double").alias("surface_pressure"),
        F.lead("cur_precipitation", 24).over(w_order).cast("double").alias("precipitation"),
        F.lead("cur_wind_speed_10m", 24).over(w_order).cast("double").alias("wind_speed_10m"),
        F.lead("cur_wind_direction_10m", 24).over(w_order).cast("double").alias("wind_direction_10m"),
        F.lead("cur_boundary_layer_height", 24).over(w_order).cast("double").alias("boundary_layer_height"),

        # Intermediate columns for thermodynamic differences & 24h trajectory windows
        F.col("cur_temperature_2m").cast("double").alias("_cur_temp"),
        F.col("cur_surface_pressure").cast("double").alias("_cur_pressure"),
        F.col("cur_boundary_layer_height").cast("double").alias("_cur_pblh"),
        F.col("cur_precipitation").cast("double").alias("_cur_precip"),
        F.col("cur_wind_speed_10m").cast("double").alias("_cur_wind"),
        F.col("cur_relative_humidity_2m").cast("double").alias("_cur_rh"),
    )

    # 2. Consolidated Stage 2 Projection: Thermodynamic, 24h Trajectory, Cyclic Time, Spatial, One-Hot
    # Bind shared Python Column expressions so no sibling alias is referenced via F.col(...)
    hour_expr = F.hour("target_time").cast("double")
    dow_expr = ((F.dayofweek(F.col("target_time")) + 5) % 7).cast("double")
    doy_angle_expr = (
        F.lit(2.0 * math.pi)
        * (F.dayofyear(F.col("target_time")).cast("double") - F.lit(1.0))
        / F.lit(365.25)
    )
    vent_cur_expr = F.col("_cur_wind") * F.col("_cur_pblh")
    rain_flag_expr = F.when(F.col("_cur_precip") > F.lit(0.1), F.lit(1.0)).otherwise(F.lit(0.0))

    lat_span = LAT_MAX - LAT_MIN
    lon_span = LON_MAX - LON_MIN

    idx_expr = F.when(F.col("station_id") == F.lit(STATION_METADATA_MAPPING[0][0]), F.lit(0))
    for st_id, _, idx in STATION_METADATA_MAPPING[1:]:
        idx_expr = idx_expr.when(F.col("station_id") == F.lit(st_id), F.lit(idx))
    idx_expr = idx_expr.otherwise(F.lit(0)).cast("integer")

    stage1_passthrough = [
        "station_id", "station_code", "station_name", "province_id", "province_name",
        "latitude", "longitude", "origin_time", "target_time", "datetime", "y",
        "pm25_lag0", "pm25_lag1", "pm25_lag3", "pm25_lag6", "pm25_lag12", "pm25_lag24", "pm25_lag48",
        "pm25_roll6", "pm25_roll24", "pm25_diff_1h", "pm25_diff_24h", "pm25_std24",
        "pm10_lag0", "aqi_lag0",
        "temperature_2m", "relative_humidity_2m", "dew_point_2m", "surface_pressure",
        "precipitation", "wind_speed_10m", "wind_direction_10m", "boundary_layer_height",
    ]

    df_feat = df_stage1.select(
        *[F.col(c) for c in stage1_passthrough],
        # Thermodynamic Derived (8)
        F.sin(F.radians(F.col("wind_direction_10m"))).cast("double").alias("wind_dir_sin"),
        F.cos(F.radians(F.col("wind_direction_10m"))).cast("double").alias("wind_dir_cos"),
        (F.col("temperature_2m") - F.col("dew_point_2m")).cast("double").alias("dew_point_deficit"),
        (F.col("wind_speed_10m") * F.col("boundary_layer_height")).cast("double").alias("ventilation_coef"),
        (F.col("temperature_2m") - F.col("_cur_temp")).cast("double").alias("temp_diff_24h"),
        (F.col("surface_pressure") - F.col("_cur_pressure")).cast("double").alias("pressure_diff_24h"),
        (F.col("boundary_layer_height") - F.col("_cur_pblh")).cast("double").alias("pblh_diff_24h"),
        F.when(
            F.count("_cur_precip").over(w_fwd24) == 24,
            F.sum("_cur_precip").over(w_fwd24),
        ).otherwise(F.lit(None)).cast("double").alias("precip_sum_24h"),

        # 24h Trajectory Integral Features (6) on w_fwd24 with == 24 guard
        F.when(
            F.count("_cur_pblh").over(w_fwd24) == 24,
            F.avg("_cur_pblh").over(w_fwd24),
        ).otherwise(F.lit(None)).cast("double").alias("blh_mean_24h"),
        F.when(
            F.count("_cur_pblh").over(w_fwd24) == 24,
            F.min("_cur_pblh").over(w_fwd24),
        ).otherwise(F.lit(None)).cast("double").alias("blh_min_24h"),
        F.when(
            F.count("_cur_wind").over(w_fwd24) == 24,
            F.avg("_cur_wind").over(w_fwd24),
        ).otherwise(F.lit(None)).cast("double").alias("wind_mean_24h"),
        F.when(
            F.count(vent_cur_expr).over(w_fwd24) == 24,
            F.avg(vent_cur_expr).over(w_fwd24),
        ).otherwise(F.lit(None)).cast("double").alias("vent_mean_24h"),
        F.when(
            F.count("_cur_rh").over(w_fwd24) == 24,
            F.avg("_cur_rh").over(w_fwd24),
        ).otherwise(F.lit(None)).cast("double").alias("rh_mean_24h"),
        F.when(
            F.count("_cur_precip").over(w_fwd24) == 24,
            F.sum(rain_flag_expr).over(w_fwd24),
        ).otherwise(F.lit(None)).cast("double").alias("rain_hours_24h"),

        # Time Target & Cyclic Time (incl. day_of_year_sin/cos on target_time)
        hour_expr.alias("hour"),
        dow_expr.alias("day_of_week"),
        F.sin(F.lit(2.0 * math.pi) * hour_expr / F.lit(24.0)).cast("double").alias("hour_sin"),
        F.cos(F.lit(2.0 * math.pi) * hour_expr / F.lit(24.0)).cast("double").alias("hour_cos"),
        F.sin(F.lit(2.0 * math.pi) * dow_expr / F.lit(7.0)).cast("double").alias("dow_sin"),
        F.cos(F.lit(2.0 * math.pi) * dow_expr / F.lit(7.0)).cast("double").alias("dow_cos"),
        F.sin(doy_angle_expr).cast("double").alias("day_of_year_sin"),
        F.cos(doy_angle_expr).cast("double").alias("day_of_year_cos"),

        # Spatial Coordinate Normalization to [-1.0, 1.0]
        ((F.lit(2.0) * (F.col("latitude") - F.lit(LAT_MIN)) / F.lit(lat_span)) - F.lit(1.0)).cast("double").alias("latitude_norm"),
        ((F.lit(2.0) * (F.col("longitude") - F.lit(LON_MIN)) / F.lit(lon_span)) - F.lit(1.0)).cast("double").alias("longitude_norm"),

        # Binary Weekend Indicator
        F.when(dow_expr >= 5.0, F.lit(1.0)).otherwise(F.lit(0.0)).cast("double").alias("is_weekend"),

        # One-Hot Station Identifiers (11)
        *[
            F.when(F.col("station_id") == F.lit(st_id), F.lit(1.0)).otherwise(F.lit(0.0)).cast("double").alias(f"station_id_{st_id}")
            for st_id in CANONICAL_STATION_IDS
        ],

        # Station Index (IntegerType)
        idx_expr.alias("station_idx"),
    )

    # 3. Boundary Trimming (Drop 24h lookback and 24h lookahead nulls = 48 boundary rows per province)
    df_valid = df_feat.filter(F.col("pm25_lag24").isNotNull() & F.col("y").isNotNull())

    # 4. Cutoff Target Date Filtering if specified
    if cutoff_target_date:
        logger.info("Applying target_time cutoff filter: target_time <= '%s'", cutoff_target_date)
        df_valid = df_valid.filter(
            F.col("target_time") <= F.to_timestamp(F.lit(cutoff_target_date), "yyyy-MM-dd HH:mm:ss")
        )

    # 5. Select canonical column order matching GOLD_FEATURE_SCHEMA (70 columns)
    final_cols = [
        "station_id", "station_code", "station_name", "province_id",
        "latitude", "longitude", "origin_time", "target_time", "datetime",
        "station_idx", "y"
    ] + CANONICAL_49_FEATURES + GOLD_EXTRA_9_FEATURES + ["province_name"]

    df_gold = df_valid.select(*final_cols)
    return df_gold


def process_gold_feature_engineering(
    spark: SparkSession,
    silver_tedp_dir: Path,
    silver_weather_dir: Path,
    output_dir: Path,
    cutoff_target_date: Optional[str] = None,
) -> Dict[str, Any]:
    """Executes the complete Gold Feature Engineering transformation, writes partitioned & sorted Parquet,
    and returns in-flight Observation DQ metrics.
    """
    logger.info("Starting Gold 58 Atmospheric Features Pipeline (49 canonical + 9 precomputed)...")
    start_time = time.time()

    df_gold = build_gold_features_dataframe(
        spark=spark,
        silver_tedp_dir=silver_tedp_dir,
        silver_weather_dir=silver_weather_dir,
        cutoff_target_date=cutoff_target_date,
    )

    purge_output_directory(output_dir)

    non_lag48_float_cols = ["y"] + CANONICAL_49_FEATURES + [
        c for c in GOLD_EXTRA_9_FEATURES if c != "pm25_lag48"
    ]
    obs_gold = Observation("dq_gold_metrics")
    gold_dq_exprs = [
        F.count(F.lit(1)).alias("total_rows"),
        F.min(F.date_format("origin_time", "yyyy-MM-dd HH:mm:ss")).alias("min_origin_time"),
        F.max(F.date_format("origin_time", "yyyy-MM-dd HH:mm:ss")).alias("max_origin_time"),
        F.min(F.date_format("target_time", "yyyy-MM-dd HH:mm:ss")).alias("min_target_time"),
        F.max(F.date_format("target_time", "yyyy-MM-dd HH:mm:ss")).alias("max_target_time"),
        F.sum(F.when(F.col("y").isNull() | F.isnan(F.col("y")), 1).otherwise(0)).alias("y_nulls"),
        F.sum(F.when(F.col("pm25_lag48").isNull() | F.isnan(F.col("pm25_lag48")), 1).otherwise(0)).alias("pm25_lag48_nulls"),
        F.sum(
            sum(
                (F.when(F.col(c).isNull() | F.isnan(F.col(c)), 1).otherwise(0) for c in non_lag48_float_cols),
                F.lit(0),
            )
        ).alias("non_lag48_nulls"),
        F.min("y").alias("y_min"),
        F.max("y").alias("y_max"),
        F.avg("y").alias("y_mean"),
        F.min("pm25_lag0").alias("pm25_lag0_min"),
        F.max("pm25_lag0").alias("pm25_lag0_max"),
        F.min("blh_mean_24h").alias("blh_mean_24h_min"),
        F.max("blh_mean_24h").alias("blh_mean_24h_max"),
        F.min("rain_hours_24h").alias("rain_hours_24h_min"),
        F.max("rain_hours_24h").alias("rain_hours_24h_max"),
    ]

    logger.info(
        "Writing Gold feature dataset to: %s (repartitioned & sorted by province_name, target_time, Snappy compressed)",
        output_dir,
    )
    df_gold_obs = (
        df_gold.repartition("province_name")
        .sortWithinPartitions("province_name", "target_time")
        .observe(obs_gold, *gold_dq_exprs)
    )
    (
        df_gold_obs.write
        .mode("overwrite")
        .partitionBy("province_name")
        .parquet(str(output_dir))
    )
    gold_dq = serialize_observation_metrics(obs_gold.get)
    export_feature_registry(output_dir=output_dir)

    elapsed = time.time() - start_time
    logger.info("Gold Feature Engineering completed in %.2f seconds. DQ metrics: %s", elapsed, gold_dq)
    return gold_dq


# ==============================================================================
# INCREMENTAL DEPENDENCY-AWARE REBUILD & FEATURE REGISTRY (GOLD V2)
# ==============================================================================

GOLD_MAX_LOOKBACK_HOURS = 48   # pm25_lag48
GOLD_MAX_LOOKAHEAD_HOURS = 24  # y = lead(24), w_fwd24 = [1, 24]

ACTIVE_39_GLOBAL_ANN_FEATURES = {
    "pm25_lag0", "pm25_lag1", "pm25_lag3", "pm25_lag6", "pm25_lag12", "pm25_lag24", "pm25_lag48",
    "pm25_roll6", "pm25_roll24", "pm25_diff_24h", "pm25_std24", "pm10_lag0", "aqi_lag0",
    "temperature_2m", "relative_humidity_2m", "dew_point_2m", "surface_pressure",
    "precipitation", "wind_speed_10m", "boundary_layer_height",
    "wind_dir_sin", "wind_dir_cos", "ventilation_coef",
    "temp_diff_24h", "pressure_diff_24h", "pblh_diff_24h", "precip_sum_24h",
    "blh_mean_24h", "blh_min_24h", "wind_mean_24h", "vent_mean_24h", "rh_mean_24h", "rain_hours_24h",
    "hour_sin", "hour_cos", "day_of_year_sin", "day_of_year_cos",
    "latitude_norm", "longitude_norm",
}


def compute_affected_gold_window(changed_start: str, changed_end: str) -> Dict[str, str]:
    """Computes exact affected Gold `origin_time` window and required Silver read halo.

    If Silver changes on [S, E]:
    - Affected Gold `origin_time` rows: [S - 24h, E + 48h] (73h span for a single changed hour)
    - Required Silver read halo:        [S - 72h, E + 72h] (supports lag48 at S-24h and lead24 at E+48h)
    """
    t_s = datetime.fromisoformat(changed_start.replace(" ", "T"))
    t_e = datetime.fromisoformat(changed_end.replace(" ", "T"))
    if t_e < t_s:
        raise ValueError(f"changed_end ({changed_end}) must be >= changed_start ({changed_start})")

    aff_start = t_s - timedelta(hours=GOLD_MAX_LOOKAHEAD_HOURS)
    aff_end = t_e + timedelta(hours=GOLD_MAX_LOOKBACK_HOURS)
    halo_start = aff_start - timedelta(hours=GOLD_MAX_LOOKBACK_HOURS)
    halo_end = aff_end + timedelta(hours=GOLD_MAX_LOOKAHEAD_HOURS)
    fmt = "%Y-%m-%d %H:%M:%S"
    return {
        "affected_origin_start": aff_start.strftime(fmt),
        "affected_origin_end": aff_end.strftime(fmt),
        "silver_halo_start": halo_start.strftime(fmt),
        "silver_halo_end": halo_end.strftime(fmt),
    }


def export_feature_registry(output_dir: Path, registry_path: Optional[Path] = None) -> Path:
    """Exports versioned Gold Feature Registry & Lineage JSON outside the Parquet directory."""
    reg_path = Path(registry_path) if registry_path else (Path(output_dir).parent / "feature_registry.json")
    all_58 = list(CANONICAL_49_FEATURES) + list(GOLD_EXTRA_9_FEATURES)

    exact_pm25_lookback = {
        "pm25_lag0": 0,
        "pm25_lag1": 1,
        "pm25_lag3": 3,
        "pm25_lag6": 6,
        "pm25_lag12": 12,
        "pm25_lag24": 24,
        "pm25_lag48": 48,
        "pm25_roll6": 6,
        "pm25_roll24": 24,
        "pm25_std24": 24,
        "pm25_diff_1h": 1,
        "pm25_diff_24h": 24,
    }
    fwd_weather_feats = {
        "precip_sum_24h", "blh_mean_24h", "blh_min_24h",
        "wind_mean_24h", "vent_mean_24h", "rh_mean_24h", "rain_hours_24h",
        "wind_dir_sin", "wind_dir_cos", "dew_point_deficit",
        "ventilation_coef", "temp_diff_24h", "pressure_diff_24h", "pblh_diff_24h",
    } | set(WEATHER_COLS)
    calendar_feats = {
        "hour_sin", "hour_cos", "dow_sin", "dow_cos", "month_sin", "month_cos", "is_weekend",
    }

    feature_entries = []
    for feat in all_58:
        if feat in exact_pm25_lookback:
            lb, la = exact_pm25_lookback[feat], 0
            vintage = "tedp_air_quality_historical"
        elif feat in fwd_weather_feats:
            lb, la = 0, 24
            vintage = "era5_reanalysis_perfect_prognosis"
        elif feat in calendar_feats:
            lb, la = 0, 0
            vintage = "calendar_deterministic"
        else:
            lb, la = 0, 0
            vintage = "static_geography"
        is_active = feat in ACTIVE_39_GLOBAL_ANN_FEATURES
        feature_entries.append({
            "name": feat,
            "group": "extra_9_catalyst" if feat in GOLD_EXTRA_9_FEATURES else "canonical_49",
            "used_by_global_ann": is_active,
            "active_in_ann": is_active,
            "lookback_hours": lb,
            "lookahead_hours": la,
            "source_vintage": vintage,
        })

    payload = {
        "schema_version": 1,
        "feature_version": "gold_v2.0",
        "source_vintage": "era5_reanalysis_perfect_prognosis_t_plus_24h",
        "gold_parquet_dir": str(output_dir),
        "total_gold_columns": 70,
        "total_materialized_features": len(all_58),
        "active_global_ann_features": len(ACTIVE_39_GLOBAL_ANN_FEATURES),
        "legacy_or_collinear_features": len(all_58) - len(ACTIVE_39_GLOBAL_ANN_FEATURES),
        "dependency_radius_hours": {
            "affected_origin_lookback_from_silver_change": GOLD_MAX_LOOKAHEAD_HOURS,
            "affected_origin_lookahead_from_silver_change": GOLD_MAX_LOOKBACK_HOURS,
            "silver_read_halo_padding_hours": GOLD_MAX_LOOKBACK_HOURS + GOLD_MAX_LOOKAHEAD_HOURS,
        },
        "meteorology_assumption": {
            "mode": "perfect_prognosis_era5_reanalysis",
            "note": "Future weather features at target_time=origin_time+24h and w_fwd24 are sourced from ERA5 reanalysis archive; live serving must monitor NWP forecast drift.",
        },
        "lineage": {
            "silver_sources": ["lakehouse_storage/silver/tedp_province", "lakehouse_storage/silver/weather_province"],
            "spatial_bounds": {"lat_min": LAT_MIN, "lat_max": LAT_MAX, "lon_min": LON_MIN, "lon_max": LON_MAX},
        },
        "features": feature_entries,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    reg_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = reg_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp_path.replace(reg_path)
    logger.info("Exported Gold Feature Registry (%d features) to: %s", len(all_58), reg_path)
    return reg_path


def rebuild_gold_incremental_province(
    spark: SparkSession,
    silver_tedp_dir: Path,
    silver_weather_dir: Path,
    output_dir: Path,
    province_name: str,
    changed_start: str,
    changed_end: str,
) -> Dict[str, Any]:
    """Dependency-aware incremental rebuild for a single province partition using Stage-then-Swap.

    Avoids Windows Spark read/write path overlap by staging into a sibling directory,
    then atomically swapping only the target `province_name=*` partition after Spark closes handles.
    """
    win = compute_affected_gold_window(changed_start, changed_end)
    aff_start = F.to_timestamp(F.lit(win["affected_origin_start"]))
    aff_end = F.to_timestamp(F.lit(win["affected_origin_end"]))

    df_recomputed = (
        build_gold_features_dataframe(
            spark=spark,
            silver_tedp_dir=silver_tedp_dir,
            silver_weather_dir=silver_weather_dir,
            province_name=province_name,
            min_silver_datetime=win["silver_halo_start"],
            max_silver_datetime=win["silver_halo_end"],
        )
        .filter((F.col("origin_time") >= aff_start) & (F.col("origin_time") <= aff_end))
    )

    df_existing_unaffected = (
        spark.read.parquet(str(output_dir))
        .filter(
            (F.col("province_name") == province_name)
            & ((F.col("origin_time") < aff_start) | (F.col("origin_time") > aff_end))
        )
    )

    df_merged = df_existing_unaffected.unionByName(df_recomputed)
    obs_inc = Observation("dq_gold_incremental")
    df_stage = (
        df_merged.coalesce(1)
        .sortWithinPartitions("province_name", "target_time")
        .observe(
            obs_inc,
            F.count(F.lit(1)).alias("total_rows"),
            F.min(F.date_format("origin_time", "yyyy-MM-dd HH:mm:ss")).alias("min_origin_time"),
            F.max(F.date_format("origin_time", "yyyy-MM-dd HH:mm:ss")).alias("max_origin_time"),
        )
    )

    staging_dir = output_dir.parent / f".staging_gold_{uuid.uuid4().hex[:10]}"
    backup_dir = output_dir.parent / f".backup_gold_{uuid.uuid4().hex[:10]}"
    try:
        (
            df_stage.write
            .mode("overwrite")
            .partitionBy("province_name")
            .parquet(str(staging_dir))
        )
        inc_dq = serialize_observation_metrics(obs_inc.get)

        staged_parts = [p for p in staging_dir.iterdir() if p.is_dir() and p.name.startswith("province_name=")]
        if len(staged_parts) != 1:
            raise RuntimeError(f"Expected 1 staged province partition, found: {[p.name for p in staged_parts]}")
        staged_part = staged_parts[0]
        target_part = output_dir / staged_part.name

        if target_part.exists():
            shutil.move(str(target_part), str(backup_dir))
        try:
            shutil.move(str(staged_part), str(target_part))
        except Exception:
            if backup_dir.exists() and not target_part.exists():
                shutil.move(str(backup_dir), str(target_part))
            raise
    finally:
        if staging_dir.exists():
            purge_output_directory(staging_dir)
        if backup_dir.exists():
            purge_output_directory(backup_dir)

    return {"province_name": province_name, "window": win, "dq": inc_dq}


def main() -> None:
    """CLI Entry point for Step 3: Silver to Gold Feature Engineering Pipeline."""
    parser = argparse.ArgumentParser(description="Step 3: Silver to Gold 58 Features Pipeline (PySpark)")
    parser.add_argument("--silver-tedp-dir", type=str, default="lakehouse_storage/silver/tedp_province",
                        help="Path to Silver TEDP directory (partitioned by province_name)")
    parser.add_argument("--silver-weather-dir", type=str, default="lakehouse_storage/silver/weather_province",
                        help="Path to Silver Weather directory (partitioned by province_name)")
    parser.add_argument("--output-dir", type=str, default="lakehouse_storage/gold/global_ann_features",
                        help="Output directory for Gold feature table")
    parser.add_argument("--cutoff-target-date", type=str, default=None,
                        help="Optional cutoff date (e.g. '2026-06-29 23:00:00')")
    parser.add_argument("--keep-ui", action="store_true", help="Keep Spark Web UI active until interrupted")
    parser.add_argument("--keep-ui-seconds", type=int, default=0, help="Seconds to hold Spark Web UI open")
    args = parser.parse_args()

    project_root = get_project_root()
    silver_tedp_dir = project_root / args.silver_tedp_dir
    silver_weather_dir = project_root / args.silver_weather_dir
    output_dir = project_root / args.output_dir

    spark = get_spark_session(
        app_name="AirQualityLakehouse_Step3_GoldFeatures",
        keep_ui=args.keep_ui,
    )

    try:
        gold_dq = process_gold_feature_engineering(
            spark=spark,
            silver_tedp_dir=silver_tedp_dir,
            silver_weather_dir=silver_weather_dir,
            output_dir=output_dir,
            cutoff_target_date=args.cutoff_target_date,
        )

        total_rows = int(gold_dq.get("total_rows") or 0)
        print(f"\nSuccessfully generated Gold Features table at: {output_dir}")
        print(f"Total Rows (Observation): {total_rows:,} (Expected 240,240 full)")
        logger.info("Gold DQ Audit Summary (Observation): %s", gold_dq)

        if args.keep_ui or args.keep_ui_seconds > 0:
            wait_for_webui(spark, keep_ui_seconds=args.keep_ui_seconds)
    finally:
        if not (args.keep_ui or args.keep_ui_seconds > 0):
            spark.stop()


if __name__ == "__main__":
    main()
