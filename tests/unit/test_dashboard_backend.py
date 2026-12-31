"""Test dashboard backend integration."""

import secrets

import pytest
from fastapi.testclient import TestClient

from backend.api import app
from frontend.api_client import ApiError, request


def test_monitoring_snapshot(monkeypatch):
    key = secrets.token_urlsafe(32)
    monkeypatch.setenv("BANKOPS_API_KEY", key)

    with TestClient(app) as client:
        response = client.get(
            "/api/v1/monitoring",
            headers={"X-API-Key": key},
        )

    assert response.status_code == 200
    result = response.json()

    assert result["silver"]["bronze_records"] == 23251
    assert result["silver"]["silver_records"] == 23251
    assert result["gold"]["gold_tables"] == 6


def test_monitoring_authentication(monkeypatch):
    monkeypatch.setenv(
        "BANKOPS_API_KEY",
        secrets.token_urlsafe(32),
    )

    with TestClient(app) as client:
        response = client.get("/api/v1/monitoring")

    assert response.status_code == 401


def test_missing_credentials(monkeypatch):
    monkeypatch.delenv("BANKOPS_API_KEY", raising=False)

    with pytest.raises(ApiError, match="authentication"):
        request("/health")
