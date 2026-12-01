"""Lakehouse Catalyst Optimizer, Partition Pruning & Observation DQ Verification Suite.

Verifies:
1. AST & Catalyst invariants: Spark Observation API present, zero `bucketBy`, zero DataFrame `.count()`,
   zero Python UDF / `toPandas`, and `TIMESTAMP_MICROS` configuration.
2. Physical execution plans: Broadcast Join (`BroadcastExchange` / `BroadcastNestedLoopJoin`) in Silver
   and Catalyst Partition Pruning (`PartitionFilters`) on Gold `province_name`.
3. Consolidated Parquet storage layout: 1 Snappy Parquet file per province partition with monotonic
   ascending timestamps and valid row-group min/max statistics across Silver and Gold.
4. Gold 70-column schema (240,240 rows, 264 `pm25_lag48` head NULLs, 0 NaNs elsewhere), single-pass
   Observation DQ reports (`lakehouse_dq_report.json/.txt`), 59-column Data Diff report (`< 1e-5`),
   and downstream Global ANN `239,976 x 39` spatiotemporal tensor splits.
"""

from __future__ import annotations

import ast
import json
import sys
import urllib.parse
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LAKEHOUSE_CODE_DIR = PROJECT_ROOT / "code" / "lakehouse"
TRAINING_CODE_DIR = PROJECT_ROOT / "code" / "training"

SILVER_PROVINCE_DIR = PROJECT_ROOT / "lakehouse_storage" / "silver" / "tedp_province"
SILVER_WEATHER_DIR = PROJECT_ROOT / "lakehouse_storage" / "silver" / "weather_province"
GOLD_FEATURES_DIR = PROJECT_ROOT / "lakehouse_storage" / "gold" / "global_ann_features"
OUTPUT_DIR = PROJECT_ROOT / "output"

DQ_TXT_REPORT = OUTPUT_DIR / "lakehouse_dq_report.txt"
DQ_JSON_REPORT = OUTPUT_DIR / "lakehouse_dq_report.json"
DIFF_REPORT = OUTPUT_DIR / "lakehouse_verification_report.txt"

EXPECTED_PROVINCES = [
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

EXPECTED_SILVER_ROWS = 240768
EXPECTED_GOLD_ROWS = 240240
EXPECTED_ANN_ROWS = 239976


def _check_partition_layout_and_sort(table_dir: Path, time_col: str, expected_rows_per_prov: int) -> None:
    if str(LAKEHOUSE_CODE_DIR) not in sys.path:
        sys.path.insert(0, str(LAKEHOUSE_CODE_DIR))
    from delta_io import active_parquet_files, is_delta_table

    assert table_dir.is_dir(), f"Missing Delta table directory: {table_dir}"
    assert is_delta_table(table_dir), f"Missing _delta_log directory in Delta table: {table_dir}"
    part_dirs = sorted(p for p in table_dir.iterdir() if p.is_dir() and p.name.startswith("province_name="))
    assert len(part_dirs) == len(EXPECTED_PROVINCES), (
        f"{table_dir}: expected {len(EXPECTED_PROVINCES)} partitions, found {len(part_dirs)}"
    )

    found_provinces = sorted(urllib.parse.unquote(p.name.split("=", 1)[1]) for p in part_dirs)
    assert found_provinces == sorted(EXPECTED_PROVINCES), (
        f"{table_dir}: province mismatch {found_provinces}"
    )

    active_by_part: dict[str, list[Path]] = {}
    for af in active_parquet_files(table_dir):
        for parent in af.parents:
            if parent.parent == table_dir and parent.name.startswith("province_name="):
                active_by_part.setdefault(parent.name, []).append(af)
                break

    for pdir in part_dirs:
        pq_files = sorted(active_by_part.get(pdir.name, []))
        assert len(pq_files) == 1, (
            f"{table_dir}/{pdir.name}: expected 1 active Delta Parquet file, found {len(pq_files)}"
        )
        pq_file = pq_files[0]
        meta = pq.read_metadata(pq_file)
        assert meta.num_rows == expected_rows_per_prov, (
            f"{table_dir}/{pdir.name}: expected {expected_rows_per_prov} rows, found {meta.num_rows}"
        )
        codec = str(meta.row_group(0).column(0).compression).upper()
        assert "SNAPPY" in codec, f"{pq_file} compression '{codec}' is not SNAPPY"

        col_names = [meta.schema.column(i).name for i in range(meta.num_columns)]
        assert time_col in col_names, f"{pq_file} missing time column '{time_col}'"
        time_col_idx = col_names.index(time_col)
        prev_rg_max = None
        for rg_idx in range(meta.num_row_groups):
            col_meta = meta.row_group(rg_idx).column(time_col_idx)
            assert col_meta.physical_type == "INT64", (
                f"{pq_file} RG {rg_idx} '{time_col}' physical_type={col_meta.physical_type} (expected INT64 / TIMESTAMP_MICROS)"
            )
            stats = col_meta.statistics
            assert stats is not None and stats.has_min_max is True, (
                f"{pq_file} RG {rg_idx} '{time_col}' has_min_max={getattr(stats, 'has_min_max', None)} (Parquet data skipping disabled)"
            )
            assert stats.min is not None and stats.max is not None and stats.min <= stats.max, (
                f"{pq_file} RG {rg_idx} '{time_col}' invalid min/max bounds: min={stats.min}, max={stats.max}"
            )
            if prev_rg_max is not None:
                assert prev_rg_max <= stats.min, (
                    f"{pq_file} RG {rg_idx} '{time_col}' non-ascending bounds across row groups: {prev_rg_max} > {stats.min}"
                )
            prev_rg_max = stats.max

        tbl = pq.read_table(pq_file, columns=[time_col])
        ts = pd.to_datetime(tbl[time_col].to_pandas())
        if getattr(ts.dt, "tz", None) is not None:
            ts = ts.dt.tz_convert("UTC").dt.tz_localize(None)
        assert ts.is_monotonic_increasing, (
            f"{table_dir}/{pdir.name}/{pq_file.name}: '{time_col}' is not monotonically ascending!"
        )
        assert ts.is_unique, (
            f"{table_dir}/{pdir.name}/{pq_file.name}: duplicate timestamps found in '{time_col}'!"
        )


def test_lakehouse_ast_and_catalyst_invariants():
    """Verify AST compliance: Observation API present, zero .count(), zero bucketBy, zero UDF/toPandas."""
    sync_path = LAKEHOUSE_CODE_DIR / "spark_sync_province.py"
    fe_path = LAKEHOUSE_CODE_DIR / "spark_feature_engineering.py"

    for script_path in (sync_path, fe_path):
        src = script_path.read_text(encoding="utf-8")
        assert "bucketBy" not in src, f"Prohibited bucketBy found in {script_path.name}"
        assert "Observation" in src and ".observe(" in src, (
            f"Spark Observation API missing from {script_path.name}"
        )
        assert "sortWithinPartitions" in src, (
            f"sortWithinPartitions missing from {script_path.name}"
        )

        tree = ast.parse(src)
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    assert node.func.id not in {"udf", "pandas_udf"}, (
                        f"Prohibited '{node.func.id}' at {script_path.name}:{node.lineno}"
                    )
                elif isinstance(node.func, ast.Attribute):
                    assert node.func.attr not in {"applyInPandas", "toPandas"}, (
                        f"Prohibited '.{node.func.attr}()' at {script_path.name}:{node.lineno}"
                    )
                    if node.func.attr == "count":
                        is_catalyst_f_count = (
                            isinstance(node.func.value, ast.Name) and node.func.value.id == "F"
                        )
                        if not is_catalyst_f_count:
                            pytest.fail(
                                f"Prohibited DataFrame .count() call at {script_path.name}:{node.lineno}"
                            )
                for kw in node.keywords:
                    if kw.arg == "inferSchema" and getattr(kw.value, "value", None) is True:
                        pytest.fail(f"Prohibited inferSchema=True at {script_path.name}:{node.lineno}")

    sync_src = sync_path.read_text(encoding="utf-8")
    assert "F.broadcast(members_meta)" in sync_src, (
        "spark_sync_province.py must wrap members_meta with F.broadcast(...)"
    )

    session_src = (LAKEHOUSE_CODE_DIR / "spark_session.py").read_text(encoding="utf-8")
    assert '"spark.sql.parquet.outputTimestampType"' in session_src and '"TIMESTAMP_MICROS"' in session_src, (
        "spark_session.py must configure spark.sql.parquet.outputTimestampType = TIMESTAMP_MICROS"
    )


def test_lakehouse_serialize_observation_metrics_helper():
    """Verify serialize_observation_metrics handles None, datetime, Decimal, and JavaObject."""
    if str(LAKEHOUSE_CODE_DIR) not in sys.path:
        sys.path.insert(0, str(LAKEHOUSE_CODE_DIR))
    from spark_session import serialize_observation_metrics

    class _FakeJavaTimestamp:
        def toString(self) -> str:
            return "2024-01-01 00:00:00.0"

    raw = {
        "total_rows": np.int64(240240),
        "empty_sum": None,
        "dt_py": datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
        "dt_java": _FakeJavaTimestamp(),
        "dec_val": Decimal("12.5"),
        "nan_val": float("nan"),
    }
    serialized = serialize_observation_metrics(raw)
    dumped = json.dumps(serialized)
    loaded = json.loads(dumped)

    assert loaded["total_rows"] == 240240
    assert loaded["empty_sum"] is None
    assert loaded["dt_py"].startswith("2024-01-01T00:00:00")
    assert loaded["dt_java"] == "2024-01-01 00:00:00"
    assert loaded["dec_val"] == 12.5
    assert loaded["nan_val"] is None


def test_lakehouse_silver_broadcast_join_physical_plan(spark_session):
    """Verify aggregate_and_interpolate_province_grid uses Broadcast Join in Spark physical plan."""
    if str(LAKEHOUSE_CODE_DIR) not in sys.path:
        sys.path.insert(0, str(LAKEHOUSE_CODE_DIR))
    from spark_sync_province import (
        aggregate_and_interpolate_province_grid,
        compute_province_members_meta,
    )

    sample_rows = [
        ("node_1", "prov_1", "Hà Nội", "ST1", 21.0, 105.8, datetime(2024, 1, 1, 0, 0), 25.0, 40.0, 75.0),
        ("node_2", "prov_2", "HCM", "ST2", 10.7, 106.8, datetime(2024, 1, 1, 1, 0), 30.0, 50.0, 85.0),
    ]
    df_sample = spark_session.createDataFrame(
        sample_rows,
        schema=[
            "node_id", "province_id", "province_name", "station_code",
            "latitude", "longitude", "datetime", "pm25", "pm10", "aqi",
        ],
    )
    members_meta = compute_province_members_meta(df_sample)
    df_grid = aggregate_and_interpolate_province_grid(
        spark_session,
        df_sample,
        members_meta,
        start_timestamp="2024-01-01 00:00:00",
        end_timestamp="2024-01-01 03:00:00",
    )
    plan_str = df_grid._jdf.queryExecution().executedPlan().toString()
    assert "BroadcastExchange" in plan_str or "BroadcastNestedLoopJoin" in plan_str, (
        f"Expected Broadcast join in physical plan, got:\n{plan_str}"
    )


def test_lakehouse_catalyst_partition_pruning_physical_plan(spark_session):
    """Verify Catalyst pushes PartitionFilters down on Gold Delta province_name partitions."""
    df = spark_session.read.format("delta").load(str(GOLD_FEATURES_DIR))
    filtered_df = df.filter(F.col("province_name") == "Hà Nội")
    executed_plan = filtered_df._jdf.queryExecution().executedPlan().toString()

    assert "PartitionFilters" in executed_plan, (
        f"Expected 'PartitionFilters' in physical plan, got: {executed_plan}"
    )
    assert "Hà Nội" in executed_plan
    assert filtered_df.count() == 21840

    multi_df = df.filter(F.col("province_name").isin("Hà Nội", "Đà Nẵng"))
    assert "PartitionFilters" in multi_df._jdf.queryExecution().executedPlan().toString()
    assert multi_df.count() == 21840 * 2


def test_lakehouse_parquet_layout_and_sort_order():
    """Verify 1 Parquet file per province partition & strictly ascending timestamps in Silver and Gold."""
    _check_partition_layout_and_sort(SILVER_PROVINCE_DIR, "datetime", 21888)
    _check_partition_layout_and_sort(SILVER_WEATHER_DIR, "datetime", 21888)
    _check_partition_layout_and_sort(GOLD_FEATURES_DIR, "target_time", 21840)


def test_lakehouse_gold_schema_70_cols_and_pm25_lag48_boundary():
    """Verify 70 Gold columns, 9 precomputed features, 240,240 rows, and 264 pm25_lag48 head NULLs."""
    if str(LAKEHOUSE_CODE_DIR) not in sys.path:
        sys.path.insert(0, str(LAKEHOUSE_CODE_DIR))
    from delta_io import read_lakehouse_pandas
    from spark_feature_engineering import GOLD_EXTRA_9_FEATURES, GOLD_FEATURE_SCHEMA

    assert len(GOLD_FEATURE_SCHEMA.fields) == 70
    assert len(GOLD_EXTRA_9_FEATURES) == 9

    df_gold = read_lakehouse_pandas(GOLD_FEATURES_DIR)
    assert len(df_gold) == EXPECTED_GOLD_ROWS
    expected_cols = [f.name for f in GOLD_FEATURE_SCHEMA.fields]
    assert set(df_gold.columns) == set(expected_cols)

    df_gold["province_name"] = df_gold["province_name"].astype(str)
    ts_target = pd.to_datetime(df_gold["target_time"])
    if getattr(ts_target.dt, "tz", None) is not None:
        ts_target = ts_target.dt.tz_convert("UTC").dt.tz_localize(None)
    df_gold["target_time"] = ts_target
    df_gold = df_gold.sort_values(["province_name", "target_time"]).reset_index(drop=True)

    non_lag48_cols = [c for c in df_gold.columns if c != "pm25_lag48"]
    assert int(df_gold[non_lag48_cols].isna().sum().sum()) == 0

    lag48_mask = df_gold["pm25_lag48"].isna().to_numpy()
    row_in_prov = df_gold.groupby("province_name", sort=False).cumcount().to_numpy()
    assert int(lag48_mask.sum()) == 264
    assert np.array_equal(lag48_mask, row_in_prov < 24)


def test_lakehouse_dq_and_diff_reports():
    """Verify non-empty Observation DQ reports (TXT & JSON) and 59-column Data Diff report."""
    assert DQ_TXT_REPORT.is_file(), f"Missing DQ TXT report: {DQ_TXT_REPORT}"
    assert DQ_JSON_REPORT.is_file(), f"Missing DQ JSON report: {DQ_JSON_REPORT}"
    assert DIFF_REPORT.is_file(), f"Missing Data Diff report: {DIFF_REPORT}"

    dq_txt = DQ_TXT_REPORT.read_text(encoding="utf-8")
    assert len(dq_txt.strip()) > 100
    assert "dq_silver_metrics" in dq_txt and "dq_gold_metrics" in dq_txt

    dq_json = json.loads(DQ_JSON_REPORT.read_text(encoding="utf-8"))
    dq_metrics = dq_json["dq_metrics"]
    assert dq_metrics["silver"]["tedp_province"]["total_rows"] == EXPECTED_SILVER_ROWS
    assert dq_metrics["silver"]["tedp_province"]["key_nulls"] == 0
    assert dq_metrics["silver"]["tedp_province"]["float_nulls"] == 0
    assert dq_metrics["silver"]["weather_province"]["total_rows"] == EXPECTED_SILVER_ROWS
    assert dq_metrics["silver"]["weather_province"]["weather_nulls"] == 0
    assert dq_metrics["gold"]["total_rows"] == EXPECTED_GOLD_ROWS
    assert dq_metrics["gold"]["y_nulls"] == 0
    assert dq_metrics["gold"]["pm25_lag48_nulls"] == 264
    assert dq_metrics["gold"]["non_lag48_nulls"] == 0

    diff_txt = DIFF_REPORT.read_text(encoding="utf-8")
    assert "PASSED" in diff_txt.upper()
    assert "240,240" in diff_txt
    assert "59 (49 canonical + 9 precomputed + 1 label y)" in diff_txt


def test_lakehouse_downstream_training_and_validation(tmp_path: Path):
    """Verify train_global_ann.load_features_dataset reads Gold without fallback and validates missing cols."""
    if str(TRAINING_CODE_DIR) not in sys.path:
        sys.path.insert(0, str(TRAINING_CODE_DIR))
    import train_global_ann

    feats, station_meta, continuous_cols, binary_and_station_cols, all_feature_cols = (
        train_global_ann.load_features_dataset(use_parquet=True)
    )
    assert len(feats) == EXPECTED_ANN_ROWS
    assert len(station_meta) == 11
    assert len(all_feature_cols) == 39
    assert int(feats[all_feature_cols + ["y"]].isna().sum().sum()) == 0

    splits = train_global_ann.prepare_spatiotemporal_splits(
        feats, station_meta, continuous_cols, all_feature_cols
    )
    assert splits.X_train.shape[-1] == 39
    assert splits.X_train.shape[1] == 11

    from delta_io import read_lakehouse_pandas
    mock_gold_dir = tmp_path / "mock_gold"
    mock_gold_dir.mkdir(parents=True, exist_ok=True)
    sample_df = read_lakehouse_pandas(GOLD_FEATURES_DIR, filters=[("province_name", "==", "Hà Nội")]).head(100)
    sample_df.drop(columns=["blh_mean_24h"]).to_parquet(mock_gold_dir / "part-0.parquet", index=False)

    with pytest.raises(ValueError, match="blh_mean_24h"):
        train_global_ann.load_features_dataset(use_parquet=True, gold_features_dir=mock_gold_dir)


def test_lakehouse_common_load_merged_timestamp_compatibility():
    """Verify common.load_merged normalizes TIMESTAMP_MICROS Parquet timestamps to tz-naive UTC cleanly."""
    if str(TRAINING_CODE_DIR) not in sys.path:
        sys.path.insert(0, str(TRAINING_CODE_DIR))
    import common

    df_pq = common.load_merged(province_name="Hà Nội", use_parquet=True)
    df_csv = common.load_merged(province_name="Hà Nội", use_parquet=False)
    assert len(df_pq) == len(df_csv) == 21888
    assert getattr(df_pq["datetime"].dt, "tz", None) is None
    df_pq = df_pq.sort_values("datetime").reset_index(drop=True)
    df_csv = df_csv.sort_values("datetime").reset_index(drop=True)
    assert (df_pq["datetime"] == df_csv["datetime"]).all()
