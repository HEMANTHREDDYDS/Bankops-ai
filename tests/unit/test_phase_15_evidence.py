"""Validate Phase 15 Delta Lake integration evidence."""

import json
from pathlib import Path

import pytest

EVIDENCE = Path(__file__).resolve().parents[2] / "docs" / "evidence"


def load_result(filename):
    return json.loads((EVIDENCE / filename).read_text(encoding="utf-8"))


def test_delta_versioning_and_restore():
    result = load_result("phase_15_delta_transactions_results.json")

    assert result["initial_records"] == 100
    assert result["updated_records"] == 10
    assert result["deleted_records"] == 5
    assert result["inserted_records"] == 20
    assert (
        result["initial_records"]
        - result["deleted_records"]
        + result["inserted_records"]
        == result["pre_restore_records"]
        == 115
    )
    assert result["restored_records"] == 100
    assert (
        result["initial_version"]
        < result["update_version"]
        < result["delete_version"]
        < result["insert_version"]
        < result["restore_version"]
    )
    assert result["time_travel_validated"]
    assert result["historical_versions_preserved"]


def test_atomic_write_protection():
    result = load_result("phase_15_delta_transactions_results.json")

    assert result["failed_writes_blocked"] == 2
    assert result["partial_write_records"] == 0
    assert result["atomicity_validated"]
    assert result["schema_enforcement_validated"]
    assert result["financial_constraint_validated"]
    assert result["expected_amount_pence"] == result["restored_amount_pence"]


def test_cdf_replication():
    result = load_result("phase_15_delta_cdf_results.json")

    assert result["change_type_counts"] == {
        "update_preimage": 10,
        "update_postimage": 10,
        "insert": 20,
        "delete": 5,
    }
    assert result["cdf_records"] == 45
    assert result["archived_change_records"] == 45
    assert result["replicated_commit_count"] == 3
    assert result["source_records"] == result["replica_records"] == 115
    assert result["replay_records_inserted"] == 0
    assert result["missing_records"] == 0
    assert result["unexpected_records"] == 0
    assert result["source_amount_pence"] == result["replica_amount_pence"]


def test_delta_optimization():
    result = load_result("phase_15_delta_cdf_results.json")

    assert result["optimization_executed"]
    assert result["files_before_optimization"] == 2
    assert result["files_after_optimization"] == 1
    assert result["file_count_reduction"] == 1
    assert result["bytes_after_optimization"] < result["bytes_before_optimization"]
    assert result["optimization_business_changes"] == 0


@pytest.mark.parametrize(
    "filename",
    [
        "phase_15_delta_transactions_results.json",
        "phase_15_delta_cdf_results.json",
    ],
)
def test_delta_financial_integrity(filename):
    result = load_result(filename)

    assert result["status"] == "PASS"
    assert result["duplicate_primary_keys"] == 0
    assert result["financial_difference_pence"] == 0
    assert result["original_bronze_version_unchanged"]
