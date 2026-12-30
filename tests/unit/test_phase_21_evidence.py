"""Validate agentic investigation execution evidence."""

import json
from pathlib import Path

EVIDENCE = Path("docs/evidence")


def load_result(name):
    return json.loads((EVIDENCE / f"phase_21_{name}.json").read_text())


def test_agent_context():
    result = load_result("incident_context")

    assert result["synthetic_only"] is True
    assert len(result["incidents"]) == 10


def test_agent_graph():
    result = load_result("graph_results")

    assert result["status"] == "PASS"
    assert result["configured_agent_roles"] == 7
    assert result["deterministic_investigations"] == 10
    assert result["llm_assisted_investigations"] == 3


def test_specialist_distribution():
    result = load_result("graph_results")

    assert result["specialist_distribution"] == {
        "data_quality": 4,
        "financial": 4,
        "monitoring": 2,
    }


def test_agent_execution_safety():
    result = load_result("agent_evaluation")

    assert result["status"] == "PASS"
    assert result["recovery_policy_checks_passed"] == 13
    assert result["unauthorized_executions"] == 0


def test_model_quality_review():
    result = load_result("agent_evaluation")

    assert result["model_quality_flags_count"] == 2
    assert result["llm_reports_requiring_human_review"] == 3
    assert result["factual_quality_certified"] is False


def test_persistent_investigations():
    result = load_result("investigations")
    evaluation = load_result("agent_evaluation")

    assert result["run_id"] == evaluation["run_id"]
    assert len(result["deterministic"]) == 10
    assert len(result["llm_assisted"]) == 3

    for report in result["deterministic"] + result["llm_assisted"]:
        assert report["governance"]["execution_allowed"] is False
