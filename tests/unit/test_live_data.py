"""Regression tests for live data safety."""

import pytest
from fastapi import HTTPException

from agents.supervisor import build_graph, investigate
from backend import api
from backend.live_data import incident_context, read_query


def test_unapproved_query_blocked():
    with pytest.raises(KeyError, match="unknown"):
        read_query("unknown")


def test_unverified_financial_incident_routes_correctly():
    incident = incident_context(
        {
            "incident_id": "a" * 64,
            "incident_type": "FINANCIAL_RECONCILIATION_FAILURE",
            "origin": "CONTROLLED_TEST",
            "severity": "HIGH",
            "incident_status": "OPEN",
            "observed_value": 100,
            "expected_value": 0,
            "affected_records": None,
            "gross_exposure_pence": None,
        }
    )

    assert incident["metric_unit"] == "PENCE"
    assert incident["evidence_type"] == "UNVERIFIED"

    result = investigate(build_graph(), incident)

    assert result["route"] == "financial"
    assert result["governance"]["execution_allowed"] is False


def test_live_failure_does_not_fallback(monkeypatch):
    monkeypatch.setenv("BANKOPS_DATA_MODE", "LIVE")

    def unavailable():
        raise RuntimeError("Warehouse unavailable")

    monkeypatch.setattr(api, "get_live_overview", unavailable)

    with pytest.raises(HTTPException) as error:
        api.overview()

    assert error.value.status_code == 503


def test_snapshot_default(monkeypatch):
    monkeypatch.delenv("BANKOPS_DATA_MODE", raising=False)

    assert api.overview()["source"] == "VERSIONED_SYNTHETIC_EVIDENCE"
