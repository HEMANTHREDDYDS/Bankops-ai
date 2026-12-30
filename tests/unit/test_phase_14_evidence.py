"""Validate Phase 14 CDC integration evidence."""

import json
from pathlib import Path

import pytest

EVIDENCE = Path(__file__).resolve().parents[2] / "docs" / "evidence"


def load_result(filename):
    return json.loads((EVIDENCE / filename).read_text(encoding="utf-8"))


def test_cdc_event_processing():
    result = load_result("phase_14_cdc_merge_results.json")

    assert result["initial_customers"] == 1000
    assert result["cdc_events"] == 205
    assert result["applied_events"] == 205
    assert result["insert_events"] == 50
    assert result["update_events"] == 131
    assert result["delete_events"] == 24
    assert result["invalid_events"] == 0
    assert (
        result["initial_customers"] + result["insert_events"] - result["delete_events"]
        == result["current_customers"]
        == 1026
    )


def test_cdc_replay_protection():
    result = load_result("phase_14_cdc_merge_results.json")

    assert result["replayed_events"] == 205
    assert result["eligible_replays"] == 0
    assert result["replay_state_unchanged"]
    assert result["deletion_tombstones"] == 24


def test_cdc_failure_detection():
    result = load_result("phase_14_cdc_recovery_results.json")

    assert result["total_event_attempts"] == 9
    assert result["applied_events"] == 4
    assert result["duplicate_events_skipped"] == 1
    assert result["out_of_order_events_detected"] == 1
    assert result["conflicting_events_blocked"] == 1
    assert result["stale_events_blocked"] == 1
    assert result["invalid_transitions_blocked"] == 1
    assert result["quarantined_attempts"] == 4
    assert (
        result["applied_events"]
        + result["duplicate_events_skipped"]
        + result["quarantined_attempts"]
        == result["total_event_attempts"]
    )


def test_cdc_controlled_recovery():
    result = load_result("phase_14_cdc_recovery_results.json")

    assert result["recovered_events"] == 2
    assert result["current_customers"] == 1025
    assert result["deletion_tombstones"] == 25
    assert result["stale_resurrection_blocked"]
    assert result["previous_cdc_state_unchanged"]


@pytest.mark.parametrize(
    "filename",
    [
        "phase_14_cdc_merge_results.json",
        "phase_14_cdc_recovery_results.json",
    ],
)
def test_cdc_state_integrity(filename):
    result = load_result(filename)

    assert result["status"] == "PASS"
    assert result["duplicate_primary_keys"] == 0
    assert result["missing_records"] == 0
    assert result["unexpected_records"] == 0
    assert result["original_bronze_versions_unchanged"]
