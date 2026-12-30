"""Evaluate RAG-assisted LangGraph investigations."""

import io
import json
from pathlib import Path
from uuid import uuid4

from databricks.sdk import WorkspaceClient

from agents.supervisor import (
    build_graph,
    investigate,
    load_context,
)
from incident_memory.rag import investigate_with_memory
from incident_memory.vector_store import load_index


def main():
    client = WorkspaceClient(profile="BANKOPS")
    index = load_index()

    incidents = load_context(Path("docs/evidence/phase_21_incident_context.json"))

    selected_types = [
        "DUPLICATE_TRANSACTION",
        "MISSING_SETTLEMENT",
        "STALE",
    ]

    analyses = {}

    def analyzer(incident, specialist):
        result = investigate_with_memory(
            index,
            incident,
            specialist,
            client,
        )

        analyses[incident["incident_id"]] = result

        return {
            key: result[key]
            for key in (
                "incident_type",
                "evidence_type",
                "assessment",
            )
        }

    graph = build_graph(analyzer=analyzer)
    reports = []

    print("=" * 60)
    print("BANKOPS AI - RAG INCIDENT INVESTIGATION")
    print("=" * 60)

    for category in selected_types:
        incident = next(item for item in incidents if item["incident_type"] == category)

        report = investigate(graph, incident)
        result = analyses[incident["incident_id"]]

        assert result["citations"]
        assert result["execution_authorized"] is False

        reports.append(
            {
                "incident_type": category,
                "investigation": report,
                "rag_analysis": result,
            }
        )

        print(f"\n[PASS] {category}")
        print("Assessment:", result["assessment"])
        print("Citations:", result["citations"])

    run_id = uuid4().hex

    summary = {
        "phase": "22.6-22.10",
        "run_id": run_id,
        "framework": "LangGraph",
        "rag_investigations": len(reports),
        "citation_validation_passed": len(reports),
        "human_review_required": len(reports),
        "factual_quality_certified": False,
        "recovery_executed": False,
        "investigations": reports,
        "status": "PASS",
    }

    payload = json.dumps(
        summary,
        indent=2,
        default=str,
    ).encode()

    directory = Path("reports/memory")
    directory.mkdir(parents=True, exist_ok=True)

    (directory / "phase_22_rag.json").write_bytes(payload)

    remote = f"/Volumes/bankops/incidents/evidence/phase_22_rag_{run_id}.json"

    client.files.upload(
        remote,
        io.BytesIO(payload),
        overwrite=False,
    )

    response = client.files.download(remote)

    with response.contents as stream:
        assert stream.read() == payload

    print("\n" + "=" * 60)
    print(
        json.dumps(
            {key: value for key, value in summary.items() if key != "investigations"},
            indent=2,
        )
    )

    print("\nEvidence:", remote)
    print("[PASS] Scoped incident memory retrieval")
    print("[PASS] RAG-assisted LangGraph investigations")
    print("[PASS] Citation validation")
    print("[PASS] Advisory-only execution")
    print("[PASS] Persistent investigation evidence")
    print("[PASS] Phase 22.6-22.10 completed")


if __name__ == "__main__":
    main()
