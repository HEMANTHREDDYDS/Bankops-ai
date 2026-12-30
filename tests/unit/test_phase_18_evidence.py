"""Validate incident management and root cause analysis evidence."""

import json
from pathlib import Path

EVIDENCE = Path("docs/evidence")


def load_result(name):
    return json.loads((EVIDENCE / f"phase_18_{name}_results.json").read_text())


def test_lifecycle_transitions():
    result = load_result("lifecycle")

    assert result["status"] == "PASS"
    assert result["invalid_transitions_blocked"] == 3
    assert result["closed_incidents"] == 1
    assert result["reopened_events"] == 1
    assert result["state_reconstruction"] == "PASS"


def test_lifecycle_audit():
    result = load_result("lifecycle")

    assert result["duplicate_events"] == 0
    assert result["broken_audit_chains"] == 0
    assert result["replay_events_inserted"] == 0

    assert (
        sum(result["state_distribution"].values()) == (result["registered_incidents"])
    )


def test_root_cause_analysis():
    result = load_result("rca")

    assert result["status"] == "PASS"
    assert result["analyzed_incidents"] == 10
    assert result["known_controlled_causes"] == 5
    assert result["operational_hypotheses"] == 5


def test_financial_impact():
    result = load_result("rca")

    assert result["settlement_affected_payments"] == 216
    assert result["settlement_gross_exposure_pence"] == 2501909

    assert sum(result["correlation_groups"].values()) == (result["analyzed_incidents"])


def test_investigation_replay():
    result = load_result("rca")

    assert result["duplicate_analysis_records"] == 0
    assert result["replay_records_inserted"] == 0

    assert result["recovery_recommendations"] == (result["analyzed_incidents"])


def test_execution_safety():
    lifecycle = load_result("lifecycle")
    rca = load_result("rca")

    assert rca["lifecycle_run_id"] == lifecycle["run_id"]
    assert lifecycle["source_registry_unchanged"] is True
    assert rca["original_source_versions_unchanged"] is True
    assert rca["autonomous_recovery_executed"] is False
