"""Read-only MCP tools for BankOps AI."""

import json
from pathlib import Path

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

from agents.supervisor import load_context
from incident_memory.corpus import build_corpus
from runbooks.recovery_policy import load_runbooks, plan_recovery

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "docs/evidence"

server = FastMCP("BankOps AI")

READ_ONLY = ToolAnnotations(
    readOnlyHint=True,
    destructiveHint=False,
    idempotentHint=True,
    openWorldHint=False,
)


def incidents():
    """Load validated synthetic incident evidence."""
    return load_context(EVIDENCE / "phase_21_incident_context.json")


def find_incident(incident_id):
    for incident in incidents():
        if incident["incident_id"] == incident_id:
            return incident

    raise ValueError("Incident not found")


@server.tool(annotations=READ_ONLY)
def get_banking_overview() -> dict:
    """Return verified banking KPI snapshot."""
    result = json.loads((EVIDENCE / "phase_16_gold_results.json").read_text())

    return {
        "source": "VERSIONED_SYNTHETIC_EVIDENCE",
        "source_run_id": result["run_id"],
        "metrics": result["banking_metrics"],
    }


@server.tool(annotations=READ_ONLY)
def list_incidents(limit: int = 10) -> dict:
    """List recorded synthetic banking incidents."""
    if not 1 <= limit <= 20:
        raise ValueError("Limit must be between 1 and 20")

    records = incidents()

    return {
        "total_incidents": len(records),
        "incidents": [
            {
                "incident_id": item["incident_id"],
                "incident_type": item["incident_type"],
                "severity": item["severity"],
                "origin": item["origin"],
            }
            for item in records[:limit]
        ],
    }


@server.tool(annotations=READ_ONLY)
def get_incident_details(incident_id: str) -> dict:
    """Retrieve one incident using its exact identifier."""
    return {"incident": find_incident(incident_id)}


@server.tool(annotations=READ_ONLY)
def get_recovery_runbook(incident_type: str) -> dict:
    """Retrieve the configured recovery runbook."""
    registry = load_runbooks()

    if incident_type not in registry:
        raise ValueError("Unknown incident category")

    return {
        "incident_type": incident_type,
        "runbook": registry[incident_type],
        "execution_authorized": False,
    }


@server.tool(annotations=READ_ONLY)
def get_incident_memory(
    incident_type: str,
    limit: int = 5,
) -> dict:
    """Retrieve historical evidence for a known incident category."""
    if not 1 <= limit <= 10:
        raise ValueError("Limit must be between 1 and 10")

    documents = [
        document
        for document in build_corpus()
        if document.get(
            "incident_type",
            document.get("category"),
        )
        == incident_type
    ]

    if not documents:
        raise ValueError("No matching historical evidence")

    return {
        "incident_type": incident_type,
        "total_documents": len(documents),
        "documents": documents[:limit],
    }


@server.tool(annotations=READ_ONLY)
def recommend_recovery(incident_id: str) -> dict:
    """Produce an advisory recovery plan without executing it."""
    incident = find_incident(incident_id)

    plan = plan_recovery(
        incident["incident_type"],
        "bankops.incidents.recovery_mcp_proposal",
        origin=incident["origin"],
        apply=False,
        approved=False,
    )

    if plan["decision"] not in {
        "DRY_RUN",
        "RECOMMEND_ONLY",
        "BLOCKED",
    }:
        raise ValueError("Unsafe recovery decision")

    return {
        "incident_id": incident_id,
        "plan": plan,
        "execution_authorized": False,
        "recovery_executed": False,
    }


if __name__ == "__main__":
    server.run(transport="stdio")
