import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "docs" / "evidence"
CONTRACTS = ROOT / "contracts" / "versions" / "transactions"


@pytest.fixture
def enforcement():
    return json.loads(
        (EVIDENCE / "phase_11_schema_enforcement_results.json")
        .read_text()
    )


@pytest.fixture
def evolution():
    return json.loads(
        (EVIDENCE / "phase_11_schema_evolution_results.json")
        .read_text()
    )


def test_enforcement_status(enforcement):
    assert enforcement["status"] == "PASS"
    assert enforcement["contract_schema_match"]


def test_original_contract(enforcement):
    assert enforcement["contract_version"] == "1.0.0"
    assert enforcement["expected_schema_fields"] == 10


def test_compatible_schemas(enforcement):
    assert enforcement["compatible_schema_tests_passed"] == 2


def test_schema_drift_detection(enforcement):
    assert enforcement["schema_drift_scenarios"] == 8
    assert enforcement["schema_drift_detected"] == 8


def test_drift_classification(enforcement):
    assert enforcement["breaking_changes_detected"] == 6
    assert enforcement["additive_changes_detected"] == 2


def test_invalid_payload_detection(enforcement):
    assert enforcement["invalid_payload_scenarios"] == 8
    assert enforcement["invalid_payloads_detected"] == 8


def test_invalid_publication_protection(enforcement):
    assert enforcement["blocked_publications"] == 8
    assert enforcement["target_unchanged_during_invalid_publications"]


def test_valid_publication(enforcement):
    assert enforcement["valid_records_inserted"] == 1000
    assert enforcement["final_target_records"] == 1000
    assert enforcement["replay_records_inserted"] == 0


def test_enforcement_reconciliation(enforcement):
    assert enforcement["duplicate_primary_keys"] == 0
    assert enforcement["missing_records"] == 0
    assert enforcement["unexpected_records"] == 0
    assert enforcement["expected_amount_pence"] == 49009361
    assert enforcement["actual_amount_pence"] == 49009361
    assert enforcement["financial_difference_pence"] == 0


def test_evolution_status(evolution):
    assert evolution["status"] == "PASS"
    assert evolution["approval_granted"]
    assert evolution["approval_mode"] == "SIMULATED_MANUAL_APPROVAL"


def test_contract_evolution(evolution):
    assert evolution["previous_contract_version"] == "1.0.0"
    assert evolution["approved_contract_version"] == "1.1.0"
    assert evolution["original_schema_fields"] == 10
    assert evolution["evolved_schema_fields"] == 12


def test_versioned_contract_consistency(evolution):
    original = json.loads(
        (CONTRACTS / "transactions_v1.0.0.json").read_text()
    )

    evolved = json.loads(
        (CONTRACTS / "transactions_v1.1.0.json").read_text()
    )

    assert original["required_fields"] == evolved["required_fields"]
    assert original["optional_fields"] == {}
    assert evolved["previous_version"] == original["version"]
    assert evolved["optional_fields"] == {
        "device_id": "string",
        "fraud_score": "double",
    }
    assert evolved["optional_fields"] == evolution["approved_optional_columns"]


def test_historical_preservation(evolution):
    assert evolution["historical_records_preserved"] == 1000


def test_backward_compatibility(evolution):
    assert evolution["backward_compatibility"] == "PASS"
    assert evolution["legacy_contract_records_inserted"] == 100
    assert evolution["new_contract_records_inserted"] == 200


def test_final_record_distribution(evolution):
    assert evolution["final_target_records"] == 1300
    assert evolution["null_optional_field_records"] == 1100
    assert evolution["populated_optional_field_records"] == 200
    assert (
        evolution["historical_records_preserved"]
        + evolution["new_contract_records_inserted"]
        + evolution["legacy_contract_records_inserted"]
        == evolution["final_target_records"]
    )


def test_unauthorized_change_protection(evolution):
    assert evolution["unauthorized_scenarios_blocked"] == 6
    assert evolution["target_unchanged_during_rejections"]


def test_quarantine_and_governance(evolution):
    assert evolution["quarantined_batch_count"] == 6
    assert evolution["quarantined_record_occurrences"] == 1200
    assert evolution["governance_audit_events"] == 12


def test_evolution_reconciliation(evolution):
    assert evolution["duplicate_primary_keys"] == 0
    assert evolution["replay_records_inserted"] == 0
    assert evolution["expected_amount_pence"] == 61077154
    assert evolution["actual_amount_pence"] == 61077154
    assert evolution["financial_difference_pence"] == 0
    assert evolution["source_target_equality"] == "PASS"


def test_original_data_protection(enforcement, evolution):
    assert enforcement["original_bronze_version_unchanged"]
    assert evolution["original_bronze_version_unchanged"]
    assert evolution["previous_target_unchanged"]


def test_combined_evidence_lineage(enforcement, evolution):
    assert evolution["previous_run_id"] == enforcement["run_id"]
    assert (
        enforcement["total_failure_scenarios_detected"]
        + evolution["unauthorized_scenarios_blocked"]
        == 22
    )
