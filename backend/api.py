"""BankOps AI REST API."""

import json
import os
from pathlib import Path
from typing import Annotated

from databricks.sdk.errors import DatabricksError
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
from backend.live_data import (
    LiveIncidentNotFound,
    get_live_incident,
    get_live_monitoring,
    get_live_overview,
    list_live_incidents,
    recommend_live_recovery,
)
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
        if live_enabled():
            return live_response(lambda: get_live_incident(incident_id))

        return get_incident_details(incident_id)["incident"]
    except (ValueError, LiveIncidentNotFound) as error:
        raise HTTPException(
            status_code=404,
            detail="Incident not found",
        ) from error


def live_enabled():
    return os.environ.get("BANKOPS_DATA_MODE") == "LIVE"


def live_response(loader):
    try:
        return loader()
    except (
        DatabricksError,
        RuntimeError,
        TimeoutError,
        KeyError,
        ValueError,
        TypeError,
    ) as error:
        raise HTTPException(
            status_code=503,
            detail="Live banking data unavailable",
        ) from error


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "service": "BankOps AI",
        "data_source": (
            "MIXED_LIVE_AND_HISTORICAL_EVIDENCE"
            if live_enabled()
            else "VERSIONED_SYNTHETIC_EVIDENCE"
        ),
        "recovery_execution_enabled": False,
    }


@router.get("/overview")
def overview() -> dict:
    if live_enabled():
        return live_response(get_live_overview)

    return get_banking_overview()


@router.get("/incidents")
def incident_registry(
    limit: Annotated[int, Query(ge=1, le=20)] = 10,
) -> dict:
    if live_enabled():
        return live_response(lambda: list_live_incidents(limit))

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
    incident = require_incident(incident_id)

    if live_enabled():
        return live_response(lambda: recommend_live_recovery(incident))

    return recommend_recovery(incident_id)


@router.get("/monitoring")
def monitoring_snapshot() -> dict:
    """Return live or historical pipeline monitoring."""
    if live_enabled():
        return live_response(get_live_monitoring)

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
