"""Validate workflow orchestration execution evidence."""

import json
from pathlib import Path

EVIDENCE = Path("docs/evidence")


def load_result(name):
    return json.loads((EVIDENCE / f"phase_19_{name}.json").read_text())


def test_baseline_workflow():
    result = load_result("success")

    assert result["status"] == "PASS"
    assert result["total_tasks"] == 4
    assert result["successful_tasks"] == 4


def test_controlled_failure():
    result = load_result("controlled_failure")

    assert result["workflow_status"] == "FAILED"
    assert result["task_results"]["silver_check"] == "FAILED"
    assert result["task_results"]["gold_check"] == "UPSTREAM_FAILED"
    assert result["gold_execution_blocked"] is True


def test_automatic_retry():
    result = load_result("recovery")

    assert result["retry_verified"] is True
    assert result["retry_count"] == 1


def test_workflow_recovery():
    result = load_result("recovery")

    assert result["status"] == "PASS"
    assert result["recovery_successful_tasks"] == 4
    assert result["original_execution_history_preserved"] is True


def test_persistent_workflow_audit():
    result = load_result("workflow_audit")

    assert result["status"] == "PASS"
    assert result["validated_workflow_runs"] == 3
    assert result["audit_records"] == 11
    assert result["successful_task_records"] == 9
    assert result["failed_task_records"] == 2
    assert result["duplicate_audit_records"] == 0


def test_schedule_safety():
    baseline = load_result("success")
    recovery = load_result("recovery")
    audit = load_result("workflow_audit")

    assert baseline["schedule"]["pause_status"] == "PAUSED"
    assert recovery["schedule_paused"] is True
    assert audit["recovery_run_id"] == str(recovery["recovery_run_id"])
