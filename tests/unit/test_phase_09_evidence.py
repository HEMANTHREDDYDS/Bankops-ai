import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "docs" / "evidence"


@pytest.fixture
def full():
    return json.loads(
        (EVIDENCE / "phase_09_full_load_results.json").read_text()
    )


@pytest.fixture
def incremental():
    return json.loads(
        (EVIDENCE / "phase_09_incremental_results.json").read_text()
    )


def test_full_load_count(full):
    assert full["final_customers"] == (
        full["initial_customers"]
        + full["new_customers"]
        - full["removed_customers"]
    )


def test_full_load_changes(full):
    assert full["initial_customers"] == (
        full["unchanged_customers"]
        + full["updated_customers"]
        + full["removed_customers"]
    )


def test_invalid_snapshots_blocked(full):
    assert full["invalid_snapshots_blocked"] == 4


def test_incremental_account_count(incremental):
    assert incremental["final_accounts"] == (
        incremental["initial_accounts"]
        + incremental["new_accounts"]
    )


def test_incremental_change_count(incremental):
    assert incremental["incoming_change_records"] == (
        incremental["new_accounts"]
        + incremental["regular_updates"]
        + incremental["late_updates_recovered"]
        + incremental["stale_updates_ignored"]
    )


def test_financial_reconciliation(incremental):
    assert (
        incremental["expected_opening_balance_pence"]
        == incremental["actual_opening_balance_pence"]
    )
    assert incremental["financial_difference_pence"] == 0


def test_watermark_recovery(incremental):
    assert incremental["watermark_reconciled"] is True
    assert (
        incremental["final_watermark"]
        > incremental["initial_watermark"]
    )


def test_late_arrival_handling(incremental):
    assert incremental["late_updates_recovered"] == 20
    assert incremental["stale_updates_ignored"] == 10
    assert incremental["strict_watermark_late_candidates"] == 0


def test_replay_protection(full, incremental):
    assert full["replay_record_growth"] == 0
    assert incremental["replay_records_inserted"] == 0
    assert incremental["replay_records_updated"] == 0


def test_bronze_protection(full, incremental):
    assert full["original_bronze_version_unchanged"]
    assert incremental["original_bronze_version_unchanged"]


def test_zero_duplicates(full, incremental):
    assert full["duplicate_primary_keys"] == 0
    assert incremental["duplicate_primary_keys"] == 0


def test_final_status(full, incremental):
    assert full["status"] == "PASS"
    assert incremental["status"] == "PASS"
