import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "docs" / "evidence"


@pytest.fixture
def ingestion():
    return json.loads(
        (EVIDENCE / "phase_08_integration_results.json").read_text()
    )


@pytest.fixture
def recovery():
    return json.loads(
        (EVIDENCE / "phase_08_recovery_results.json").read_text()
    )


def test_ingestion_status(ingestion):
    assert ingestion["status"] == "PASS"


def test_entity_coverage(ingestion):
    assert ingestion["bronze_entities"] == 8
    assert len(ingestion["entity_results"]) == 8


def test_record_reconciliation(ingestion):
    assert ingestion["bronze_records"] == 23251
    assert sum(
        row["actual_records"] for row in ingestion["entity_results"]
    ) == ingestion["bronze_records"]


def test_duplicate_protection(ingestion):
    assert ingestion["duplicate_primary_keys"] == 0


def test_source_target_equality(ingestion):
    assert ingestion["source_target_mismatches"] == 0


def test_financial_reconciliation(ingestion):
    assert ingestion["transaction_amount_pence"] == 497476727
    assert ingestion["settlement_arithmetic_failures"] == 0


def test_registry_completion(ingestion):
    assert ingestion["completed_registry_entries"] == 8


def test_monitoring_evidence(ingestion):
    assert ingestion["audit_validation"] == "PASS"
    assert ingestion["quarantine_validation"] == "PASS"
    assert ingestion["recovery_evidence_validation"] == "PASS"


def test_recovery_completeness(recovery):
    assert recovery["recovered_records"] == recovery["missing_records"]
    assert (
        recovery["committed_before_failure"]
        + recovery["recovered_records"]
        == recovery["source_records"]
    )


def test_recovery_safety(recovery):
    assert recovery["duplicate_records"] == 0
    assert recovery["replay_records_inserted"] == 0
    assert recovery["financial_difference_pence"] == 0
    assert recovery["original_bronze_version_unchanged"] is True
