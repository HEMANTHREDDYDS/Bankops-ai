"""Authenticated local and embedded API transport."""

import asyncio
import os

import httpx

from backend.api import app as backend_app


class ApiError(RuntimeError):
    """Dashboard API connection failure."""


async def embedded_request(path, method, key):
    transport = httpx.ASGITransport(app=backend_app)

    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://bankops.internal",
        headers={"X-API-Key": key},
        trust_env=False,
    ) as client:
        return await client.request(method, path)


def request(path, method="GET"):
    key = os.environ.get("BANKOPS_API_KEY")

    if not key:
        raise ApiError("API authentication is not configured")

    mode = os.environ.get("BANKOPS_API_MODE", "HTTP")

    try:
        if mode == "EMBEDDED":
            response = asyncio.run(embedded_request(path, method, key))

        elif mode == "HTTP":
            with httpx.Client(
                base_url=os.environ.get(
                    "BANKOPS_API_URL",
                    "http://127.0.0.1:8000",
                ),
                headers={"X-API-Key": key},
                timeout=15,
                trust_env=False,
            ) as client:
                response = client.request(method, path)

        else:
            raise ApiError("Unsupported API mode")

        response.raise_for_status()

        return response.json()

    except httpx.HTTPStatusError as error:
        raise ApiError(f"Backend returned HTTP {error.response.status_code}") from error

    except httpx.HTTPError as error:
        raise ApiError("Cannot connect to BankOps API") from error
