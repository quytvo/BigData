"""Snapshot-safe Delta Lake & Parquet I/O utilities for Python/PyArrow consumers.

Guarantees that non-Spark readers (Global ANN training, baseline benchmarks,
Docker workload profiler, storage benchmark, and automated tests) ALWAYS resolve
active Parquet files through `_delta_log/` when reading a Delta Table, preventing
duplicate reads of historical/tombstoned versions while preserving PyArrow
Column Projection Pushdown and Hive Partition Pruning.
"""

from __future__ import annotations

import json
import urllib.parse
from pathlib import Path
from typing import Any, List, Optional, Sequence, Set, Tuple

import pandas as pd
import pyarrow.dataset as ds_pa
import pyarrow.parquet as pq


def is_delta_table(path: Path) -> bool:
    """Return True if `path` contains a Delta Lake `_delta_log` transaction directory."""
    p = Path(path)
    return p.is_dir() and (p / "_delta_log").is_dir()


def _delta_table_version_from_log(path: Path) -> Optional[int]:
    """Read the latest committed version integer directly from `_delta_log/*.json`."""
    log_dir = Path(path) / "_delta_log"
    if not log_dir.is_dir():
        return None
    versions: List[int] = []
    for f in log_dir.glob("*.json"):
        stem = f.stem
        if stem.isdigit():
            versions.append(int(stem))
    return max(versions) if versions else None


def get_delta_version(path: Path) -> Optional[int]:
    """Return current Delta table version, or None if not a Delta table."""
    if not is_delta_table(path):
        return None
    try:
        from deltalake import DeltaTable
        return int(DeltaTable(str(path)).version())
    except Exception:
        return _delta_table_version_from_log(path)


def _active_files_from_delta_log_fallback(path: Path) -> List[Path]:
    """Pure-Python `_delta_log` replay fallback when `deltalake` is unavailable."""
    root = Path(path).resolve()
    log_dir = root / "_delta_log"
    active: dict[str, Path] = {}
    for commit_file in sorted(log_dir.glob("*.json")):
        if not commit_file.stem.isdigit():
            continue
        for line in commit_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            entry = json.loads(line)
            if "add" in entry and entry["add"] is not None:
                rel = urllib.parse.unquote(entry["add"]["path"])
                active[rel] = root / rel
            elif "remove" in entry and entry["remove"] is not None:
                rel = urllib.parse.unquote(entry["remove"]["path"])
                active.pop(rel, None)
    return sorted(active.values())


def active_parquet_files(path: Path) -> List[Path]:
    """Return ONLY active Parquet data files referenced by the latest Delta snapshot.

    Falls back to scanning `*.parquet` if `path` is a plain Parquet directory.
    """
    p = Path(path).resolve()
    if is_delta_table(p):
        try:
            from deltalake import DeltaTable
            dt = DeltaTable(str(p))
            uris = dt.file_uris()
            out: List[Path] = []
            for uri in uris:
                if uri.startswith("file://"):
                    parsed = urllib.parse.urlparse(uri)
                    local_path = urllib.parse.unquote(parsed.path)
                    if len(local_path) >= 3 and local_path[0] == "/" and local_path[2] == ":":
                        local_path = local_path[1:]
                    out.append(Path(local_path))
                else:
                    out.append(Path(uri))
            return sorted(out)
        except Exception:
            return _active_files_from_delta_log_fallback(p)
    return sorted(f for f in p.rglob("*.parquet") if "_delta_log" not in f.parts)


def active_table_size_bytes(path: Path, include_log: bool = True) -> int:
    """Return total active bytes of a Delta or Parquet table (active data files + optional `_delta_log`)."""
    p = Path(path).resolve()
    if p.is_file():
        return p.stat().st_size
    total = sum(f.stat().st_size for f in active_parquet_files(p) if f.is_file())
    if include_log and is_delta_table(p):
        log_dir = p / "_delta_log"
        for f in log_dir.rglob("*"):
            if f.is_file() and not f.name.endswith(".crc"):
                total += f.stat().st_size
    return total


def active_table_row_count(path: Path) -> int:
    """Return exact row count of active Parquet files in a Delta or Parquet table."""
    return sum(pq.ParquetFile(f).metadata.num_rows for f in active_parquet_files(path))


def _build_pyarrow_filter(filters: Optional[Sequence[Tuple[str, str, Any]]]):
    if not filters:
        return None
    expr = None
    for col, op, val in filters:
        field = ds_pa.field(col)
        if op in ("==", "="):
            cond = field == val
        elif op == "!=":
            cond = field != val
        elif op == "in":
            cond = field.isin(list(val))
        elif op == ">=":
            cond = field >= val
        elif op == "<=":
            cond = field <= val
        elif op == ">":
            cond = field > val
        elif op == "<":
            cond = field < val
        else:
            raise ValueError(f"Unsupported filter operator: {op}")
        expr = cond if expr is None else (expr & cond)
    return expr


def get_lakehouse_schema_names(path: Path) -> Set[str]:
    """Return column names from the active Delta snapshot (or plain Parquet dataset)."""
    p = Path(path)
    if is_delta_table(p):
        try:
            from deltalake import DeltaTable
            return set(DeltaTable(str(p)).to_pyarrow_dataset().schema.names)
        except Exception:
            files = active_parquet_files(p)
            return set(ds_pa.dataset([str(f) for f in files], format="parquet", partitioning="hive").schema.names)
    return set(ds_pa.dataset(str(p), format="parquet", partitioning="hive").schema.names)


def read_lakehouse_pandas(
    path: Path,
    columns: Optional[Sequence[str]] = None,
    filters: Optional[Sequence[Tuple[str, str, Any]]] = None,
    version: Optional[int] = None,
) -> pd.DataFrame:
    """Read a Delta Table (latest or Time Travel `version`) or plain Parquet directory into Pandas.

    Preserves native PyArrow Column Projection Pushdown (`columns`) and Partition Pruning (`filters`).
    """
    p = Path(path)
    col_list = list(columns) if columns is not None else None
    pa_filter = _build_pyarrow_filter(filters)

    if is_delta_table(p):
        try:
            from deltalake import DeltaTable
            dt = DeltaTable(str(p), version=version) if version is not None else DeltaTable(str(p))
            dataset = dt.to_pyarrow_dataset()
            return dataset.to_table(columns=col_list, filter=pa_filter).to_pandas()
        except Exception:
            if version is not None:
                raise
            files = active_parquet_files(p)
            dataset = ds_pa.dataset([str(f) for f in files], format="parquet", partitioning="hive")
            return dataset.to_table(columns=col_list, filter=pa_filter).to_pandas()

    dataset = ds_pa.dataset(str(p), format="parquet", partitioning="hive")
    return dataset.to_table(columns=col_list, filter=pa_filter).to_pandas()


def spark_read_lakehouse(spark, path: Path):
    """Read a Delta Table via `spark.read.format('delta')` or fall back to Parquet."""
    p = Path(path)
    if is_delta_table(p):
        return spark.read.format("delta").load(str(p))
    return spark.read.parquet(str(p))
