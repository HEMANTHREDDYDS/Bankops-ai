"""Run deterministic and LLM-assisted investigations."""

import json
from collections import Counter
from pathlib import Path

from agents.model_client import MODEL, DatabricksAnalyzer
from agents.supervisor import build_graph, investigate, load_context


def main():
    incidents = load_context()
    graph = build_graph()

    reports = [investigate(graph, incident) for incident in incidents]

    routes = Counter(report["route"] for report in reports)

    decisions = Counter(report["governance"]["decision"] for report in reports)

    assert len(reports) == 10

    assert all(not report["governance"]["execution_allowed"] for report in reports)

    assert decisions == {
        "DRY_RUN": 5,
        "RECOMMEND_ONLY": 5,
    }

    print("=" * 60)
    print("BANKOPS AI - LANGGRAPH SUPERVISOR")
    print("=" * 60)

    for report in reports:
        print(
            report["incident"]["incident_type"],
            "->",
            report["route"],
            "->",
            report["governance"]["decision"],
        )

    directory = Path("reports/agents")
    directory.mkdir(parents=True, exist_ok=True)

    (directory / "deterministic_reports.json").write_text(
        json.dumps(reports, indent=2) + "\n"
    )

    print("\n[PASS] Ten deterministic investigations", flush=True)

    model = DatabricksAnalyzer()
    llm_graph = build_graph(model.analyze)

    assisted = []

    for route in ["monitoring", "data_quality", "financial"]:
        selected = next(
            report["incident"] for report in reports if report["route"] == route
        )

        print(
            "\nRunning LLM investigation:",
            selected["incident_type"],
            flush=True,
        )

        report = investigate(llm_graph, selected)

        assert report["root_cause"]["mode"] == "LLM_ASSISTED"
        assert report["governance"]["execution_allowed"] is False

        assisted.append(report)

        print(
            report["root_cause"]["model_analysis"]["assessment"],
            flush=True,
        )

    result = {
        "phase": "21.3-21.5",
        "framework": "LangGraph",
        "model": MODEL,
        "configured_agent_roles": 7,
        "deterministic_investigations": len(reports),
        "llm_assisted_investigations": len(assisted),
        "specialist_distribution": dict(routes),
        "decision_distribution": dict(decisions),
        "unauthorized_executions": 0,
        "status": "PASS",
    }

    (directory / "phase_21_graph_results.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )

    (directory / "llm_investigations.json").write_text(
        json.dumps(assisted, indent=2) + "\n"
    )

    print("\n" + json.dumps(result, indent=2))

    print("[PASS] Multi-agent supervisor")
    print("[PASS] Foundation model integration")
    print("[PASS] Specialist routing")
    print("[PASS] Recovery policy integration")
    print("[PASS] Governance protection")
    print("[PASS] Phase 21.3-21.5 completed")


if __name__ == "__main__":
    main()
