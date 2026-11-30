"""Quy đổi ngược I_PM2.5 (VN_AQI) -> Nồng độ PM2.5 (µg/m³) theo QĐ 1459/QĐ-TCMT
bằng Native Spark SQL (Pure Catalyst / Tungsten Whole-Stage Codegen, 0 Python UDF).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

# Bảng ngưỡng chuẩn theo Bảng 2, Quyết định 1459/QĐ-TCMT
AQI_BREAKPOINTS = (0.0, 50.0, 100.0, 150.0, 200.0, 300.0, 400.0, 500.0)
PM25_BREAKPOINTS = (0.0, 25.0, 50.0, 80.0, 150.0, 250.0, 350.0, 500.0)


def aqi_to_pm25_sql_expr(col_name: str = "pm25") -> Column:
    """Biểu thức Native Spark SQL (Pure Catalyst) quy đổi I_PM2.5 -> PM2.5 (µg/m³).

    - Thực thi 100% trên JVM (Whole-Stage Code Generation), không tốn chi phí
      serialization JVM <-> Python như Python UDF.
    - Giữ nguyên NULL/NaN để bước nội suy (interpolation) phía sau chạy trực tiếp
      trên nồng độ µg/m³ đã quy đổi.
    - Hỗ trợ ngoại suy tuyến tính khi I_PM2.5 > 500 (hệ số góc 1.5 của bậc 400-500).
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


def convert_df_aqi_to_pm25(df: DataFrame, col_name: str = "pm25") -> DataFrame:
    """Áp dụng quy đổi Native Spark SQL lên DataFrame (sau lọc outlier, trước nội suy)."""
    return df.withColumn(col_name, aqi_to_pm25_sql_expr(col_name))
