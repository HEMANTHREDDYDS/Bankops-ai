"""Validate Phase 12 Databricks integration evidence."""

import json
from pathlib import Path

import pytest

EVIDENCE = Path(__file__).resolve().parents[2] / "docs" / "evidence"


def load_result(filename):
    return json.loads((EVIDENCE / filename).read_text(encoding="utf-8"))


def test_schema_inference():
    result = load_result("phase_12_schema_inference_results.json")

    assert result["status"] == "PASS"
    assert result["schema_hints_validated"]
    assert result["schema_unchanged"]
    assert result["unexpected_fields_preserved"]
    assert result["rescued_records"] == 20
    assert result["final_target_records"] == 120
    assert result["unauthorized_columns_added"] == 0


def test_schema_evolution():
    result = load_result("phase_12_auto_evolution_results.json")

    assert result["status"] == "PASS"
    assert result["schema_change_detected"]
    assert result["initial_schema_fields"] == 11
    assert result["evolved_schema_fields"] == 12
    assert result["schema_tracking_entries"] >= 2
    assert result["checkpoint_restart"] == "PASS"


def test_controlled_recovery():
    result = load_result("phase_12_auto_evolution_results.json")

    assert result["invalid_type_records_detected"] == 10
    assert result["quarantined_records"] == 10
    assert result["corrected_records"] == 10
    assert result["protected_records"] == 130
    assert result["raw_records"] == 140


@pytest.mark.parametrize(
    "filename",
    [
        "phase_12_schema_inference_results.json",
        "phase_12_auto_evolution_results.json",
    ],
)
def test_financial_integrity(filename):
    result = load_result(filename)

    assert result["status"] == "PASS"
    assert result["duplicate_primary_keys"] == 0
    assert result["replay_records_inserted"] == 0
    assert result["missing_records"] == 0
    assert result["unexpected_records"] == 0
    assert result["financial_difference_pence"] == 0
    assert result["expected_amount_pence"] == result["actual_amount_pence"]
    assert result["original_bronze_version_unchanged"]
