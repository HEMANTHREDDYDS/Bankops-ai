"""Validate API endpoints and security boundaries."""

import json
import os
import secrets
from pathlib import Path
from uuid import uuid4

from fastapi.testclient import TestClient

from backend.api import app


def main():
    checks = []

    print("=" * 60)
    print("BANKOPS AI - FASTAPI BACKEND VALIDATION")
    print("=" * 60)

    os.environ.pop("BANKOPS_API_KEY", None)

    with TestClient(app) as client:

        def check(method, path, expected_status):
            response = client.request(method, path)

            assert response.status_code == expected_status, (
                f"{method} {path}: {response.text}"
            )

            checks.append(
                {
                    "method": method,
                    "path": path,
                    "actual_status": response.status_code,
                    "expected_status": expected_status,
                }
            )

            print(f"[PASS] {method} {path} -> {response.status_code}")

            return response.json()

        check("GET", "/health", 200)

        check("GET", "/api/v1/overview", 503)

        key = secrets.token_urlsafe(32)
        os.environ["BANKOPS_API_KEY"] = key

        check("GET", "/api/v1/overview", 401)

        client.headers["X-API-Key"] = secrets.token_urlsafe(32)

        check("GET", "/api/v1/overview", 401)

        client.headers["X-API-Key"] = key

        overview = check("GET", "/api/v1/overview", 200)

        assert overview["metrics"]["total_transactions"] == 10000

        registry = check("GET", "/api/v1/incidents", 200)

        assert registry["total_incidents"] == 10

        duplicate = next(
            item
            for item in registry["incidents"]
            if item["incident_type"] == "DUPLICATE_TRANSACTION"
        )

        settlement = next(
            item
            for item in registry["incidents"]
            if item["incident_type"] == "MISSING_SETTLEMENT"
        )

        incident_id = duplicate["incident_id"]
        settlement_id = settlement["incident_id"]

        base = f"/api/v1/incidents/{incident_id}"

        detail = check("GET", base, 200)

        assert detail["incident"]["incident_id"] == incident_id

        check(
            "GET",
            "/api/v1/runbooks/DUPLICATE_TRANSACTION",
            200,
        )

        memory = check(
            "GET",
            "/api/v1/memory/DUPLICATE_TRANSACTION",
            200,
        )

        assert memory["total_documents"] == 3

        rag = check("GET", "/api/v1/rag", 200)

        assert len(rag["investigations"]) == 3

        investigation = check(
            "POST",
            base + "/investigate",
            200,
        )

        assert investigation["execution_authorized"] is False
        assert investigation["recovery_executed"] is False

        recovery = check(
            "GET",
            base + "/recovery-plan",
            200,
        )

        assert recovery["plan"]["decision"] == "DRY_RUN"

        manual = check(
            "GET",
            f"/api/v1/incidents/{settlement_id}/recovery-plan",
            200,
        )

        assert manual["plan"]["decision"] == "RECOMMEND_ONLY"

        check("GET", "/api/v1/incidents?limit=1000", 422)
        check("GET", "/api/v1/incidents/INVALID", 422)
        check("GET", "/api/v1/incidents/" + "0" * 64, 404)
        check("POST", base + "/execute", 404)

    result = {
        "phase": "24.1-24.10",
        "run_id": uuid4().hex,
        "framework": "FastAPI",
        "test_transport": "IN_PROCESS_HTTP",
        "api_endpoints": 9,
        "total_requests_validated": len(checks),
        "successful_requests": sum(item["actual_status"] == 200 for item in checks),
        "rejected_requests": sum(item["actual_status"] >= 400 for item in checks),
        "authentication": "PASS",
        "fail_closed_configuration": "PASS",
        "input_validation": "PASS",
        "langgraph_integration": "PASS",
        "rag_evidence_integration": "PASS",
        "recovery_execution_enabled": False,
        "unauthorized_recovery_executions": 0,
        "data_source": "VERSIONED_SYNTHETIC_EVIDENCE",
        "checks": checks,
        "status": "PASS",
    }

    path = Path("reports/api/phase_24_results.json")
    path.parent.mkdir(parents=True, exist_ok=True)

    path.write_text(json.dumps(result, indent=2) + "\n")

    print(
        "\n"
        + json.dumps(
            {key: value for key, value in result.items() if key != "checks"}, indent=2
        )
    )

    print("\n[PASS] REST API validation")
    print("[PASS] API key authentication")
    print("[PASS] Missing configuration protection")
    print("[PASS] Request validation")
    print("[PASS] LangGraph integration")
    print("[PASS] Recovery execution protection")
    print("[PASS] Phase 24 experiment completed")


if __name__ == "__main__":
    main()
