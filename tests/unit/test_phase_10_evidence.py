import json
from pathlib import Path

import pytest

EVIDENCE_DIR = (
    Path(__file__).resolve().parents[2]
    / "docs"
    / "evidence"
)


@pytest.fixture
def ingestion():
    return json.loads(
        (EVIDENCE_DIR / "phase_10_autoloader_results.json")
        .read_text()
    )


@pytest.fixture
def recovery():
    return json.loads(
        (EVIDENCE_DIR / "phase_10_recovery_results.json")
        .read_text()
    )


def test_ingestion_status(ingestion):
    assert ingestion["status"] == "PASS"


def test_total_ingestion(ingestion):
    assert ingestion["source_records"] == 10000
    assert ingestion["final_target_records"] == 10000


def test_incremental_file_counts(ingestion):
    assert ingestion["initial_ingestion_records"] == 4000
    assert ingestion["second_ingestion_records"] == 3500
    assert ingestion["third_ingestion_records"] == 2500


def test_ingestion_replay(ingestion):
    assert ingestion["replay_records_ingested"] == 0


def test_ingestion_duplicates(ingestion):
    assert ingestion["duplicate_primary_keys"] == 0


def test_record_reconciliation(ingestion):
    assert ingestion["missing_records"] == 0
    assert ingestion["unexpected_records"] == 0


def test_financial_reconciliation(ingestion):
    assert ingestion["source_amount_pence"] == 497476727
    assert ingestion["target_amount_pence"] == 497476727
    assert ingestion["financial_difference_pence"] == 0


def test_checkpoint_persistence(ingestion):
    assert ingestion["checkpoint_exists"]
    assert {"commits", "metadata", "offsets", "sources"}.issubset(
        ingestion["checkpoint_entries"]
    )


def test_checkpoint_restart(recovery):
    assert recovery["checkpoint_restart"] == "PASS"
    assert recovery["restart_records_ingested"] == 0


def test_duplicate_detection(recovery):
    assert recovery["raw_target_records"] == 1200
    assert recovery["duplicate_business_records_detected"] == 200


def test_duplicate_protection(recovery):
    assert recovery["duplicate_business_records_removed"] == 200
    assert recovery["protected_target_records"] == 1000
    assert recovery["protected_duplicate_primary_keys"] == 0


def test_replay_protection(recovery):
    assert recovery["file_replay_records_ingested"] == 0
    assert recovery["business_replay_records_inserted"] == 0


def test_conflict_detection(recovery):
    assert recovery["conflict_scenarios_detected"] == 2
    assert recovery["conflict_target_unchanged"]


def test_financial_overstatement(recovery):
    assert recovery["raw_financial_overstatement_pence"] == 11214245
    assert (
        recovery["raw_amount_pence"]
        - recovery["expected_amount_pence"]
        == 11214245
    )


def test_protected_financial_reconciliation(recovery):
    assert recovery["expected_amount_pence"] == 49009361
    assert recovery["protected_amount_pence"] == 49009361
    assert recovery["financial_difference_pence"] == 0


def test_original_data_protection(ingestion, recovery):
    assert ingestion["original_bronze_version_unchanged"]
    assert recovery["original_bronze_version_unchanged"]
    assert recovery["previous_ingestion_unchanged"]


def test_evidence_lineage(ingestion, recovery):
    assert recovery["previous_run_id"] == ingestion["run_id"]


def test_final_recovery_status(recovery):
    assert recovery["status"] == "PASS"
    assert recovery["source_target_equality"] == "PASS"
