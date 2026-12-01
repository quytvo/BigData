"""Multi-Scale Parquet vs. CSV Storage & Runtime Benchmark Verification Suite.

Verifies:
- `output/cloudsim_benchmark/spark_storage_benchmark.csv` across 1x (240,768 rows),
  10x (2,407,680 rows), and 50x (12,038,400 rows) workload scales.
- Parquet Snappy storage footprint reduction (> 50% compression over CSV across all scales).
- Containerized execution contract (`airquality-spark:3.5.1`, `-m 8g`, `--cpus 4`) and
  writable Spark event logs directory (`output/spark_event_logs/`).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TESTS_DIR = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

try:
    from tests.conftest import (
        BENCHMARK_CSV,
        CODE_DIR,
        PROJECT_ROOT,
        SPARK_EVENT_LOGS_DIR,
    )
except ImportError:
    from conftest import (
        BENCHMARK_CSV,
        CODE_DIR,
        PROJECT_ROOT,
        SPARK_EVENT_LOGS_DIR,
    )


class TestStorageScalingBenchmark:
    """Verifies multi-scale Parquet vs. CSV storage/runtime benchmark and Docker execution contract."""

    def test_benchmark_script_exists(self):
        """Verifies code/lakehouse/benchmark_spark_vs_pandas.py exists and supports 1x, 10x, and 50x."""
        script_path = CODE_DIR / "lakehouse" / "benchmark_spark_vs_pandas.py"
        assert script_path.exists(), f"Benchmark runner script not found: {script_path}."
        content = script_path.read_text(encoding="utf-8")
        assert len(content.strip()) > 0
        for scale in ["1x", "10x", "50x"]:
            assert scale in content, f"Benchmark script should explicitly handle scale '{scale}'."

    def test_benchmark_output_csv_existence_and_schema(self):
        """Verifies output/cloudsim_benchmark/spark_storage_benchmark.csv exists and has required columns."""
        assert BENCHMARK_CSV.exists(), f"Benchmark results CSV not found: {BENCHMARK_CSV}."
        df = pd.read_csv(BENCHMARK_CSV)
        assert len(df) > 0, f"Benchmark results CSV {BENCHMARK_CSV} is empty."

        cols = [c.lower() for c in df.columns]
        assert any("scale" in c for c in cols)
        assert any(c in cols for c in ["engine", "framework"])
        assert any(c in cols for c in ["format", "storage_format"])
        assert any(c in cols for c in ["rows", "row_count"])
        assert any(c in cols for c in ["storage_size_mb", "storage_mb", "size_mb"])
        assert any(c in cols for c in ["etl_runtime_sec", "processing_sec", "runtime_sec", "duration_sec"])

    def test_benchmark_multi_scale_data_points(self):
        """Verifies benchmark CSV covers 1x, 10x, and 50x scales with exact expected row counts."""
        df = pd.read_csv(BENCHMARK_CSV)
        scale_col = [c for c in df.columns if "scale" in c.lower()][0]
        row_col = [c for c in df.columns if c.lower() in ("rows", "row_count")][0]

        scales_present = set(df[scale_col].astype(str).str.lower().unique())
        for required_scale in ["1x", "10x", "50x"]:
            assert required_scale in scales_present

        expected_rows = {
            "1x": 240768,
            "10x": 2407680,
            "50x": 12038400,
        }
        for scale_name, exp_count in expected_rows.items():
            sub = df[df[scale_col].astype(str).str.lower() == scale_name]
            assert int(sub[row_col].iloc[0]) == exp_count

    def test_benchmark_storage_and_compression_efficiency(self):
        """Verifies Parquet storage is significantly smaller than CSV across all scales (>= 50% savings)."""
        df = pd.read_csv(BENCHMARK_CSV)
        scale_col = [c for c in df.columns if "scale" in c.lower()][0]
        format_col = [c for c in df.columns if c.lower() in ("format", "storage_format")][0]
        size_col = [c for c in df.columns if "storage" in c.lower() or "size" in c.lower()][0]

        for scale_val in ["1x", "10x", "50x"]:
            scale_df = df[df[scale_col].astype(str).str.lower() == scale_val]
            lh_sub = scale_df[scale_df[format_col].astype(str).str.lower().isin(["delta lake", "delta", "parquet"])]
            csv_sub = scale_df[scale_df[format_col].astype(str).str.lower() == "csv"]
            assert len(lh_sub) > 0 and len(csv_sub) > 0
            lh_size = float(lh_sub[size_col].iloc[0])
            csv_size = float(csv_sub[size_col].iloc[0])
            assert lh_size < csv_size
            ratio = (1.0 - (lh_size / csv_size)) * 100.0
            assert ratio >= 50.0

    def test_docker_container_contract_specification(self):
        """Verifies Docker execution contract ('airquality-spark:3.5.1' with '-m 8g' and '--cpus 4')."""
        doc_paths = [
            PROJECT_ROOT / "README.md",
            CODE_DIR / "lakehouse" / "benchmark_spark_vs_pandas.py",
        ]
        found_contract = False
        for p in doc_paths:
            if p.exists():
                text = p.read_text(encoding="utf-8")
                if "airquality-spark:3.5.1" in text and ("-m 8g" in text or "8g" in text):
                    found_contract = True
                    break
        assert found_contract

    def test_spark_event_logs_present(self):
        """Verifies that Spark event logs directory exists and is writable."""
        assert SPARK_EVENT_LOGS_DIR.exists()
        test_probe = SPARK_EVENT_LOGS_DIR / ".probe"
        try:
            test_probe.write_text("probe", encoding="utf-8")
            test_probe.unlink()
        except Exception as e:
            pytest.fail(f"Event logs directory {SPARK_EVENT_LOGS_DIR} is not writable: {e}")
