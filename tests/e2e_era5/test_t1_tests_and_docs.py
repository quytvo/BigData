"""Tier 1 equivalence-class E2E tests for Features F7 (Test Suite Sync) and F8 (Change Log & Docs)."""

from __future__ import annotations

import ast
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict

import pandas as pd
import pytest

from tests.e2e_era5.conftest import (
    E2E_END_LOCAL,
    E2E_GOLD_ROWS,
    E2E_HOURS_PER_PROVINCE,
    E2E_SILVER_ROWS,
    E2E_START_LOCAL,
    Era5Paths,
    assert_not_f7_subprocess,
    scan_doc_for_drifted_features,
    scan_doc_for_openmeteo_historical_contradictions,
    scan_doc_for_stale_tokens,
)

pytestmark = pytest.mark.tier1


def _extract_top_level_constants(py_path: Path) -> Dict[str, Any]:
    """Safely extract literal module-level assignments via AST without importing tests/conftest.py."""
    tree = ast.parse(py_path.read_text(encoding="utf-8"))
    out: Dict[str, Any] = {}
    for node in tree.body:
        target_name = None
        value_node = None
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            target_name = node.targets[0].id
            value_node = node.value
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            target_name = node.target.id
            value_node = node.value
        if target_name and value_node is not None:
            try:
                out[target_name] = ast.literal_eval(value_node)
            except Exception:
                pass
    return out


# ==============================================================================
# F7: Test Suite Synchronization (5 Tests)
# ==============================================================================


def test_f7_conftest_constants_synchronized_to_era5(era5_paths: Era5Paths) -> None:
    """T1-F7-01: Verify tests/conftest.py constants are updated to 01/2024-06/2026 ERA5 counts."""
    conftest_path = era5_paths.tests_dir / "conftest.py"
    assert conftest_path.is_file(), f"Missing {conftest_path}"
    consts = _extract_top_level_constants(conftest_path)

    assert consts.get("EXPECTED_HOURS_PER_PROVINCE") == E2E_HOURS_PER_PROVINCE
    assert consts.get("EXPECTED_TOTAL_SILVER_ROWS") == E2E_SILVER_ROWS
    assert consts.get("EXPECTED_GOLD_ROWS_FULL") == E2E_GOLD_ROWS
    assert consts.get("START_TIMESTAMP") == E2E_START_LOCAL
    assert consts.get("END_TIMESTAMP") == E2E_END_LOCAL


def test_f7_step_tests_no_stale_280632_hardcodes(era5_paths: Era5Paths) -> None:
    """T1-F7-02: Verify tests/test_*.py contain no stale 280632/280104/279840/25512 or 2023-12-11 constants."""
    stale_tokens = (
        "280632",
        "280104",
        "279840",
        "25512",
        f"{'2023'}-12-11",
        f"{'2026'}-11-07",
    )
    test_files = sorted(era5_paths.tests_dir.glob("test_*.py"))
    assert test_files, "No tests/test_*.py files found"

    violations: list[str] = []
    for tf in test_files:
        text = tf.read_text(encoding="utf-8", errors="replace")
        for idx, line in enumerate(text.splitlines(), start=1):
            stripped = line.strip()
            if stripped.startswith("#"):
                continue
            for tok in stale_tokens:
                if re.search(rf"(?<!\d){re.escape(tok)}(?!\d)", line):
                    violations.append(f"{tf.name}:{idx}: found '{tok}' -> {stripped[:90]}")
    assert not violations, "Stale constants found in tests/:\n" + "\n".join(violations)


@pytest.mark.slow_cli
def test_f7_existing_step2_bronze_silver_passes(era5_paths: Era5Paths) -> None:
    """T1-F7-03: Run synchronized Step 2 Bronze/Silver tests and assert exit code 0."""
    assert_not_f7_subprocess()
    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "tests/test_step2_bronze_silver.py",
            "tests/test_step2_adversarial.py",
            "tests/test_step2_partition_pruning.py",
            "-q",
        ],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert proc.returncode == 0, f"Step 2 tests failed (rc={proc.returncode}):\n{proc.stdout}\n{proc.stderr}"


@pytest.mark.slow_cli
def test_f7_existing_step3_silver_gold_passes(era5_paths: Era5Paths) -> None:
    """T1-F7-04: Run synchronized Step 3 Silver/Gold tests and assert exit code 0."""
    assert_not_f7_subprocess()
    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "tests/test_step3_silver_gold.py",
            "tests/test_step3_adversarial.py",
            "-q",
        ],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert proc.returncode == 0, f"Step 3 tests failed (rc={proc.returncode}):\n{proc.stdout}\n{proc.stderr}"


@pytest.mark.slow_cli
def test_f7_existing_step4_and_step5_and_cloudsim_pass(era5_paths: Era5Paths) -> None:
    """T1-F7-05: Run synchronized Step 4, Step 5, and CloudSim tests and assert exit code 0."""
    assert_not_f7_subprocess()
    env = {**os.environ, "E2E_F7_SUBPROCESS": "1"}
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "tests/test_step4_adversarial.py",
            "tests/test_step4_challenger2_adversarial.py",
            "tests/test_step5_benchmark_docker.py",
            "tests/test_cloudsim_benchmark.py",
            "tests/test_challenger_storage_pruning.py",
            "-q",
        ],
        cwd=str(era5_paths.root),
        env=env,
        capture_output=True,
        text=True,
        timeout=360,
    )
    assert proc.returncode == 0, f"Step 4/5/CloudSim tests failed (rc={proc.returncode}):\n{proc.stdout}\n{proc.stderr}"


# ==============================================================================
# F8: Change Log & Docs Update (5 Tests)
# ==============================================================================


def test_f8_era5_migration_changelog_complete(era5_paths: Era5Paths) -> None:
    """T1-F8-01: Verify docs/era5_migration_changelog.md exists and documents window, counts, and components."""
    changelog = era5_paths.changelog_md
    assert changelog.is_file(), f"Missing ERA5 migration changelog: {changelog}"
    text = changelog.read_text(encoding="utf-8")
    assert len(text) > 500, f"Changelog suspiciously short ({len(text)} chars)"

    for required in (
        "2024-01-01",
        "2026-06-30",
        "reanalysis-era5-single-levels",
        "era5_cds",
    ):
        assert required in text, f"Changelog missing required reference: '{required}'"

    assert ("21,888" in text or "21.888" in text or "21888" in text)
    assert ("240,768" in text or "240.768" in text or "240768" in text)
    assert ("240,240" in text or "240.240" in text or "240240" in text)

    lowered = text.lower()
    for component in ("crawl_data", "lakehouse", "training", "simulation", "tests"):
        assert component in lowered, f"Changelog does not mention changed component '{component}'"


def test_f8_readme_synchronized_to_era5_window(era5_paths: Era5Paths) -> None:
    """T1-F8-02: Verify README.md reflects 01/2024-06/2026, ERA5 CDS source, and zero stale counts."""
    text = era5_paths.readme_md.read_text(encoding="utf-8")
    assert "2024-01-01" in text or "01/2024" in text
    assert "2026-06-30" in text or "06/2026" in text
    assert ("240,768" in text or "240.768" in text or "240768" in text)
    assert "era5" in text.lower()

    stale = scan_doc_for_stale_tokens(text)
    assert not stale, f"README.md still contains stale pre-migration tokens: {stale}"


def test_f8_core_architecture_docs_synchronized(era5_paths: Era5Paths) -> None:
    """T1-F8-03: Verify core architecture docs reflect 01/2024-06/2026, ERA5, and canonical 49 features."""
    doc_names = (
        "project_overview.md",
        "pipeline_detail.md",
        "overview.md",
        "preprocessing_data_normalization_plan.md",
    )
    for name in doc_names:
        doc_path = era5_paths.docs_dir / name
        assert doc_path.is_file(), f"Missing core doc: {doc_path}"
        text = doc_path.read_text(encoding="utf-8")
        stale = scan_doc_for_stale_tokens(text)
        assert not stale, f"{name} contains stale pre-migration tokens: {stale}"
        assert "era5" in text.lower(), f"{name} does not reference ERA5"

    pipeline_text = (era5_paths.docs_dir / "pipeline_detail.md").read_text(encoding="utf-8")
    drifted = scan_doc_for_drifted_features(pipeline_text)
    assert not drifted, f"pipeline_detail.md retains drifted feature names: {drifted}"


def test_f8_no_contradictory_openmeteo_historical_claims(era5_paths: Era5Paths) -> None:
    """T1-F8-04: Verify README.md and docs/*.md contain zero active historical Open-Meteo Archive claims."""
    targets = [era5_paths.readme_md, *sorted(era5_paths.docs_dir.glob("*.md"))]
    violations: list[str] = []
    for path in targets:
        if path.name == "era5_migration_changelog.md":
            continue
        text = path.read_text(encoding="utf-8")
        for line_no, line in scan_doc_for_openmeteo_historical_contradictions(text):
            violations.append(f"{path.name}:{line_no}: {line}")
    assert not violations, "Contradictory historical Open-Meteo claims found:\n" + "\n".join(violations)


def test_f8_benchmark_and_checkpoint_docs_synchronized(era5_paths: Era5Paths) -> None:
    """T1-F8-05: Verify CloudSim/CLO5 docs match current output/cloudsim_benchmark/ metrics & 01/2024-06/2026."""
    clo5_doc = era5_paths.docs_dir / "clo5_cloud_cost_tradeoff.md"
    cs_doc = era5_paths.docs_dir / "cloudsim_benchmark.md"
    assert clo5_doc.is_file() and cs_doc.is_file()

    for p in (clo5_doc, cs_doc, *sorted(era5_paths.docs_dir.glob("review_checkpoint_step*.md"))):
        text = p.read_text(encoding="utf-8")
        stale = scan_doc_for_stale_tokens(text)
        assert not stale, f"{p.name} contains stale tokens: {stale}"

    # Verify CLO5 doc references updated 1x single makespan or steady cost from cost_comparison.csv
    comp = pd.read_csv(era5_paths.cost_comparison_csv)
    one_x_single = comp[(comp["scale"] == "1x") & (comp["config"] == "single")].iloc[0]
    makespan_val = float(one_x_single["makespan_sec"])
    clo5_text = clo5_doc.read_text(encoding="utf-8")
    # Check integer or 1-decimal formatted makespan (either dot or comma decimal separator)
    m_dot = f"{makespan_val:.1f}"
    m_comma = m_dot.replace(".", ",")
    assert (m_dot in clo5_text or m_comma in clo5_text or f"{round(makespan_val)}" in clo5_text), (
        f"clo5_cloud_cost_tradeoff.md does not reflect updated 1x single makespan (~{m_dot}s)"
    )
