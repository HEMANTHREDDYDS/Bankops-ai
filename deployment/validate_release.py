"""BankOps AI end-to-end release validation."""

import json
import os
import secrets
from pathlib import Path
from time import perf_counter

from fastapi.testclient import TestClient

from backend.api import app


def main():
    os.environ["BANKOPS_DATA_MODE"] = "LIVE"

    key = secrets.token_urlsafe(32)
    os.environ["BANKOPS_API_KEY"] = key

    client = TestClient(app)
    headers = {"X-API-Key": key}
    results = []

    def check(method, path, expected=200, authenticated=True):
        start = perf_counter()

        response = client.request(
            method,
            path,
            headers=headers if authenticated else {},
        )

        elapsed = round(perf_counter() - start, 4)

        assert response.status_code == expected, (path, response.status_code)

        results.append(
            {
                "method": method,
                "endpoint": path,
                "status_code": expected,
                "duration_seconds": elapsed,
            }
        )

        print(f"[PASS] {method} {path}: {expected}")
        return response.json()

    check("GET", "/health", authenticated=False)

    check(
        "GET",
        "/api/v1/overview",
        expected=401,
        authenticated=False,
    )

    overview = check("GET", "/api/v1/overview")
    monitoring = check("GET", "/api/v1/monitoring")
    registry = check("GET", "/api/v1/incidents")

    assert overview["source"] == "LIVE_UNITY_CATALOG"
    assert monitoring["data_source"] == "LIVE_UNITY_CATALOG"
    assert overview["reconciliation"] == "PASS"

    incident = next(
        row
        for row in registry["incidents"]
        if row["incident_type"] == "FINANCIAL_RECONCILIATION_FAILURE"
    )

    incident_id = incident["incident_id"]
    base = f"/api/v1/incidents/{incident_id}"

    check("GET", base)

    investigation = check("POST", f"{base}/investigate")
    recovery = check("GET", f"{base}/recovery-plan")

    assert investigation["investigation"]["route"] == "financial"
    assert investigation["execution_authorized"] is False
    assert recovery["recovery_executed"] is False

    check("GET", "/api/v1/runbooks/FINANCIAL_RECONCILIATION_FAILURE")
    check("GET", "/api/v1/memory/DUPLICATE_TRANSACTION")
    check("GET", "/api/v1/rag")

    check("POST", f"{base}/execute", expected=404)
    check("GET", "/api/v1/incidents?limit=1000", expected=422)
    check("GET", "/api/v1/incidents/INVALID", expected=422)

    health = monitoring["health"]

    result = {
        "phase": "28.1-28.3",
        "data_source": "LIVE_UNITY_CATALOG",
        "test_transport": "IN_PROCESS_HTTP",
        "requests_validated": len(results),
        "banking_transactions": overview["metrics"]["total_transactions"],
        "incidents": registry["total_incidents"],
        "quality_checks": health["total_checks"],
        "failed_quality_checks": health["failed_checks"],
        "freshness_alerts": health["freshness_alerts"],
        "pipeline_health": health["health_status"],
        "authentication": "PASS",
        "financial_reconciliation": "PASS",
        "recovery_execution_protection": "PASS",
        "financial_specialist_routing": "PASS",
        "production_certified": False,
        "request_results": results,
        "status": "PASS",
    }

    directory = Path("reports/deployment")
    directory.mkdir(parents=True, exist_ok=True)

    path = directory / "phase_28_release_validation.json"
    path.write_text(json.dumps(result, indent=2) + "\n")

    print(json.dumps(result, indent=2))
    print("[PASS] Final end-to-end release validation")


if __name__ == "__main__":
    main()
