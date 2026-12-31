"""Authenticated HTTP client for the dashboard."""

import os

import httpx


class ApiError(RuntimeError):
    """Dashboard API connection failure."""


def request(path, method="GET"):
    base_url = os.environ.get(
        "BANKOPS_API_URL",
        "http://127.0.0.1:8000",
    )

    key = os.environ.get("BANKOPS_API_KEY")

    if not key:
        raise ApiError("API authentication is not configured")

    try:
        with httpx.Client(
            base_url=base_url,
            headers={"X-API-Key": key},
            timeout=15,
            trust_env=False,
        ) as client:
            response = client.request(method, path)
            response.raise_for_status()
            return response.json()

    except httpx.HTTPStatusError as error:
        raise ApiError(f"Backend returned HTTP {error.response.status_code}") from error

    except httpx.HTTPError as error:
        raise ApiError("Cannot connect to BankOps API") from error
