"""Validate controlled recovery execution evidence."""

import json
from pathlib import Path

EVIDENCE = Path("docs/evidence")


def load_result(name):
    return json.loads((EVIDENCE / f"phase_20_{name}.json").read_text())


def test_runbook_registry():
    result = load_result("runbook_results")

    assert result["status"] == "PASS"
    assert result["registered_runbooks"] == 10
    assert result["dry_run_default"] is True
    assert result["actual_recovery_actions_executed"] == 0


def test_execution_plan():
    result = load_result("execution_plan")

    assert result["synthetic_only"] is True
    assert len(result["controlled_plans"]) == 5
    assert len(result["manual_plans"]) == 5


def test_recovery_execution():
    result = load_result("recovery_results")

    assert result["status"] == "PASS"
    assert result["recovery_scenarios"] == 5
    assert result["successful_recoveries"] == 5
    assert result["recovery_success_rate_percent"] == 100


def test_recovery_reconciliation():
    result = load_result("recovery_results")

    assert result["total_affected_records"] == 9
    assert result["total_recovered_records"] == 500
    assert result["financial_difference_pence"] == 0
    assert result["duplicate_recovered_records"] == 0


def test_recovery_safety():
    result = load_result("recovery_results")

    assert result["approval_mode"] == "SIMULATED_APPROVAL"
    assert result["high_risk_actions_blocked_without_approval"] == 3
    assert result["manual_recommendations_not_executed"] == 5
    assert result["original_source_versions_unchanged"] is True


def test_replay_protection():
    result = load_result("recovery_results")
    plan = load_result("execution_plan")

    assert result["replay_records_inserted"] == 0
    assert result["run_id"] == plan["plan_id"]
    assert result["recovery_target"] == plan["target"]
