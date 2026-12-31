"""BankOps AI REST API."""

import json
from pathlib import Path
from typing import Annotated

from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    HTTPException,
    Query,
)
from fastapi import Path as ApiPath

from agents.supervisor import build_graph, investigate
from backend.auth import require_api_key
from mcp_server.server import (
    get_banking_overview,
    get_incident_details,
    get_incident_memory,
    get_recovery_runbook,
    list_incidents,
    recommend_recovery,
)

ROOT = Path(__file__).resolve().parents[1]

app = FastAPI(
    title="BankOps AI",
    description="Synthetic banking reliability and intelligence API",
    version="0.1.0",
)

router = APIRouter(
    prefix="/api/v1",
    dependencies=[Depends(require_api_key)],
)

IncidentId = Annotated[
    str,
    ApiPath(pattern=r"^[a-f0-9]{64}$"),
]

Category = Annotated[
    str,
    ApiPath(
        min_length=1,
        max_length=64,
        pattern=r"^[A-Z_]+$",
    ),
]


def require_incident(incident_id):
    try:
        return get_incident_details(incident_id)["incident"]
    except ValueError as error:
        raise HTTPException(
            status_code=404,
            detail="Incident not found",
        ) from error


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "service": "BankOps AI",
        "data_source": "VERSIONED_SYNTHETIC_EVIDENCE",
        "recovery_execution_enabled": False,
    }


@router.get("/overview")
def overview() -> dict:
    return get_banking_overview()


@router.get("/incidents")
def incident_registry(
    limit: Annotated[int, Query(ge=1, le=20)] = 10,
) -> dict:
    return list_incidents(limit)


@router.get("/incidents/{incident_id}")
def incident_details(incident_id: IncidentId) -> dict:
    return {"incident": require_incident(incident_id)}


@router.get("/runbooks/{incident_type}")
def runbook(incident_type: Category) -> dict:
    try:
        return get_recovery_runbook(incident_type)
    except ValueError as error:
        raise HTTPException(
            status_code=404,
            detail="Runbook not found",
        ) from error


@router.get("/memory/{incident_type}")
def memory(
    incident_type: Category,
    limit: Annotated[int, Query(ge=1, le=10)] = 5,
) -> dict:
    try:
        return get_incident_memory(incident_type, limit)
    except ValueError as error:
        raise HTTPException(
            status_code=404,
            detail="Historical evidence not found",
        ) from error


@router.get("/rag")
def saved_rag_investigations() -> dict:
    path = ROOT / "docs/evidence/phase_22_rag_results.json"

    evidence = json.loads(path.read_text())

    if evidence["status"] != "PASS":
        raise HTTPException(
            status_code=503,
            detail="RAG evidence unavailable",
        )

    return {
        "source_run_id": evidence["run_id"],
        "data_source": "SAVED_RAG_EXPERIMENT",
        "investigations": [
            {
                "incident_type": item["incident_type"],
                "assessment": item["rag_analysis"]["assessment"],
                "citations": item["rag_analysis"]["citations"],
                "human_review_required": True,
            }
            for item in evidence["investigations"]
        ],
        "factual_quality_certified": False,
    }


@router.post("/incidents/{incident_id}/investigate")
def investigate_incident(incident_id: IncidentId) -> dict:
    incident = require_incident(incident_id)

    report = investigate(
        build_graph(),
        incident,
    )

    return {
        "incident_id": incident_id,
        "mode": "DETERMINISTIC_ADVISORY",
        "investigation": report,
        "execution_authorized": False,
        "recovery_executed": False,
    }


@router.get("/incidents/{incident_id}/recovery-plan")
def recovery_plan(incident_id: IncidentId) -> dict:
    require_incident(incident_id)

    return recommend_recovery(incident_id)


@router.get("/monitoring")
def monitoring_snapshot() -> dict:
    """Return verified pipeline monitoring snapshots."""
    files = {
        "silver": "phase_16_silver_results.json",
        "gold": "phase_16_gold_results.json",
        "monitoring": "phase_17_monitoring_results.json",
        "incidents": "phase_17_incidents_results.json",
        "workflow": "phase_19_success.json",
    }

    return {
        "data_source": "VERSIONED_SYNTHETIC_EVIDENCE",
        **{
            name: json.loads((ROOT / "docs/evidence" / filename).read_text())
            for name, filename in files.items()
        },
    }


app.include_router(router)
