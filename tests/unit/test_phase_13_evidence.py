"""Validate Phase 13 Structured Streaming integration evidence."""

import json
from pathlib import Path

import pytest

EVIDENCE = Path(__file__).resolve().parents[2] / "docs" / "evidence"


def load_result(filename):
    return json.loads((EVIDENCE / filename).read_text(encoding="utf-8"))


def test_micro_batch_processing():
    result = load_result("phase_13_streaming_results.json")

    assert result["initial_records"] == 300
    assert result["incremental_records"] == 50
    assert result["final_target_records"] == 350
    assert result["total_nonempty_micro_batches"] == 4
    assert result["initial_run"]["input_records"] == 300
    assert result["incremental_run"]["input_records"] == 50
    assert result["replay_run"]["input_records"] == 0


def test_checkpoint_and_timestamp_integrity():
    result = load_result("phase_13_streaming_results.json")

    assert (
        result["initial_run"]["query_id"]
        == result["incremental_run"]["query_id"]
        == result["replay_run"]["query_id"]
    )
    assert result["invalid_latency_records"] == 0
    assert result["missing_processing_timestamps"] == 0


def test_stateful_streaming():
    result = load_result("phase_13_stateful_results.json")

    assert result["watermark_minutes"] == 10
    assert result["window_minutes"] == 5
    assert result["duplicate_records_removed"] == 1
    assert result["acceptable_late_events"] == 1
    assert result["expired_late_events"] == 1
    assert result["finalized_streaming_windows"] == 3
    assert result["finalized_streaming_records"] == 5
    assert result["final_reconciled_records"] == 7
    assert result["historical_late_window_recovered"]


@pytest.mark.parametrize(
    "filename",
    [
        "phase_13_streaming_results.json",
        "phase_13_stateful_results.json",
    ],
)
def test_financial_reconciliation(filename):
    result = load_result(filename)

    assert result["status"] == "PASS"
    assert result["duplicate_primary_keys"] == 0
    assert result["missing_records"] == 0
    assert result["unexpected_records"] == 0
    replay_records = (
        result["replay_run"]["input_records"]
        if filename == "phase_13_streaming_results.json"
        else result["replay_records_inserted"]
    )

    assert replay_records == 0
    assert result["financial_difference_pence"] == 0
    assert result["expected_amount_pence"] == result["actual_amount_pence"]
    assert result["original_bronze_version_unchanged"]
