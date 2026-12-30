"""Validate REST API behavior and security."""

import secrets

import pytest
from fastapi.testclient import TestClient

from backend.api import app


@pytest.fixture
def client(monkeypatch):
    key = secrets.token_urlsafe(32)

    monkeypatch.setenv("BANKOPS_API_KEY", key)

    with TestClient(app) as test_client:
        test_client.headers["X-API-Key"] = key
        yield test_client


def find_id(client, category):
    records = client.get("/api/v1/incidents").json()["incidents"]

    return next(
        item["incident_id"] for item in records if item["incident_type"] == category
    )


def test_health(client):
    assert client.get("/health").status_code == 200


def test_missing_configuration(client, monkeypatch):
    monkeypatch.delenv("BANKOPS_API_KEY")

    assert client.get("/api/v1/overview").status_code == 503


def test_weak_configuration(client, monkeypatch):
    monkeypatch.setenv("BANKOPS_API_KEY", "short")

    assert client.get("/api/v1/overview").status_code == 503


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/api/v1/overview"),
        ("GET", "/api/v1/incidents"),
        ("GET", "/api/v1/incidents/" + "0" * 64),
        ("GET", "/api/v1/runbooks/DUPLICATE_TRANSACTION"),
        ("GET", "/api/v1/memory/DUPLICATE_TRANSACTION"),
        ("GET", "/api/v1/rag"),
        ("POST", "/api/v1/incidents/" + "0" * 64 + "/investigate"),
        ("GET", "/api/v1/incidents/" + "0" * 64 + "/recovery-plan"),
    ],
)
def test_protected_endpoints(client, method, path):
    client.headers.pop("X-API-Key")

    assert client.request(method, path).status_code == 401


def test_invalid_key(client):
    client.headers["X-API-Key"] = secrets.token_urlsafe(32)

    assert client.get("/api/v1/overview").status_code == 401


def test_overview(client):
    result = client.get("/api/v1/overview")

    assert result.status_code == 200
    assert result.json()["metrics"]["total_transactions"] == 10000


def test_incident_registry(client):
    result = client.get("/api/v1/incidents").json()

    assert result["total_incidents"] == 10


def test_incident_details(client):
    incident_id = find_id(client, "DUPLICATE_TRANSACTION")

    response = client.get(f"/api/v1/incidents/{incident_id}")

    assert response.status_code == 200
    assert response.json()["incident"]["incident_id"] == incident_id


def test_runbook_and_memory(client):
    category = "DUPLICATE_TRANSACTION"

    assert client.get(f"/api/v1/runbooks/{category}").status_code == 200
    assert client.get(f"/api/v1/memory/{category}").status_code == 200


def test_saved_rag(client):
    result = client.get("/api/v1/rag").json()

    assert len(result["investigations"]) == 3
    assert result["factual_quality_certified"] is False

    assert all(item["human_review_required"] for item in result["investigations"])


def test_langgraph_investigation(client):
    incident_id = find_id(client, "DUPLICATE_TRANSACTION")

    response = client.post(f"/api/v1/incidents/{incident_id}/investigate")

    assert response.status_code == 200
    assert response.json()["execution_authorized"] is False
    assert response.json()["recovery_executed"] is False


@pytest.mark.parametrize(
    ("category", "decision"),
    [
        ("DUPLICATE_TRANSACTION", "DRY_RUN"),
        ("MISSING_SETTLEMENT", "RECOMMEND_ONLY"),
    ],
)
def test_advisory_recovery(client, category, decision):
    incident_id = find_id(client, category)

    result = client.get(f"/api/v1/incidents/{incident_id}/recovery-plan").json()

    assert result["plan"]["decision"] == decision
    assert result["recovery_executed"] is False


@pytest.mark.parametrize(
    ("path", "status"),
    [
        ("/api/v1/incidents?limit=-1", 422),
        ("/api/v1/incidents?limit=1000", 422),
        ("/api/v1/incidents/INVALID", 422),
        ("/api/v1/incidents/" + "0" * 64, 404),
        ("/api/v1/runbooks/UNKNOWN", 404),
    ],
)
def test_invalid_requests(client, path, status):
    assert client.get(path).status_code == status


def test_recovery_execution_unavailable(client):
    incident_id = find_id(client, "DUPLICATE_TRANSACTION")

    response = client.post(f"/api/v1/incidents/{incident_id}/execute")

    assert response.status_code == 404
