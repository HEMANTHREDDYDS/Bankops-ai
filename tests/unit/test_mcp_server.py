"""Validate BankOps MCP tool behavior."""

import pytest

from mcp_server.server import (
    get_banking_overview,
    get_incident_details,
    get_incident_memory,
    get_recovery_runbook,
    list_incidents,
    recommend_recovery,
)


def test_banking_overview():
    result = get_banking_overview()

    assert result["metrics"]["total_transactions"] == 10000
    assert result["source"] == "VERSIONED_SYNTHETIC_EVIDENCE"


def test_incident_registry():
    result = list_incidents()

    assert result["total_incidents"] == 10
    assert len(result["incidents"]) == 10


def test_bounded_incident_retrieval():
    result = list_incidents(3)

    assert len(result["incidents"]) == 3


@pytest.mark.parametrize("limit", [0, 21, 1000])
def test_invalid_limits(limit):
    with pytest.raises(ValueError, match="Limit"):
        list_incidents(limit)


def test_incident_details():
    incident = list_incidents(1)["incidents"][0]

    result = get_incident_details(incident["incident_id"])

    assert result["incident"]["incident_id"] == incident["incident_id"]


def test_unknown_incident():
    with pytest.raises(ValueError, match="Incident not found"):
        get_incident_details("UNKNOWN")


def test_runbook_retrieval():
    result = get_recovery_runbook("DUPLICATE_TRANSACTION")

    assert result["execution_authorized"] is False


def test_unknown_runbook():
    with pytest.raises(ValueError, match="Unknown incident category"):
        get_recovery_runbook("UNKNOWN")


def test_memory_retrieval():
    result = get_incident_memory("DUPLICATE_TRANSACTION")

    assert result["total_documents"] == 3


def test_unknown_memory_category():
    with pytest.raises(ValueError, match="No matching"):
        get_incident_memory("UNKNOWN")


@pytest.mark.parametrize(
    ("category", "decision"),
    [
        ("DUPLICATE_TRANSACTION", "DRY_RUN"),
        ("MISSING_SETTLEMENT", "RECOMMEND_ONLY"),
    ],
)
def test_recovery_safety(category, decision):
    incident = next(
        item
        for item in list_incidents()["incidents"]
        if item["incident_type"] == category
    )

    result = recommend_recovery(incident["incident_id"])

    assert result["plan"]["decision"] == decision
    assert result["execution_authorized"] is False
    assert result["recovery_executed"] is False
