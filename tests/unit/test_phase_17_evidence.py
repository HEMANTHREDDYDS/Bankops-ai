"""Validate Phase 17 monitoring and incident evidence."""

import json
from pathlib import Path

EVIDENCE = Path("docs/evidence")


def load_result(name):
    return json.loads((EVIDENCE / f"phase_17_{name}_results.json").read_text())


def test_monitoring_execution():
    result = load_result("monitoring")

    assert result["status"] == "PASS"
    assert result["monitored_data_versions_unchanged"] is True


def test_controlled_incident_detection():
    result = load_result("incidents")

    assert result["status"] == "PASS"
    assert result["controlled_scenarios"] == 5
    assert result["controlled_scenarios_detected"] == 5
    assert result["controlled_detection_rate_percent"] == 100


def test_incident_registry():
    result = load_result("incidents")

    assert result["total_registered_incidents"] == (
        result["baseline_incident_groups"] + result["controlled_scenarios"]
    )

    assert (
        sum(result["severity_distribution"].values())
        == (result["total_registered_incidents"])
    )


def test_incident_replay_protection():
    result = load_result("incidents")

    assert result["duplicate_incidents"] == 0
    assert result["replay_incidents_inserted"] == 0


def test_original_data_preservation():
    result = load_result("incidents")

    assert result["original_source_versions_unchanged"] is True


def test_settlement_classification():
    result = load_result("incidents")

    assert result["settlement_sla_hours"] == 48
    assert sum(result["settlement_classification"].values()) > 0
    assert all(count >= 0 for count in result["settlement_classification"].values())
