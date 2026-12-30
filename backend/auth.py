"""API authentication with fail-closed configuration."""

import os
import secrets
from typing import Annotated

from fastapi import Depends, HTTPException
from fastapi.security import APIKeyHeader

key_header = APIKeyHeader(
    name="X-API-Key",
    auto_error=False,
)


def require_api_key(
    provided: Annotated[str | None, Depends(key_header)],
) -> None:
    expected = os.environ.get("BANKOPS_API_KEY")

    if not expected or len(expected) < 32:
        raise HTTPException(
            status_code=503,
            detail="API authentication is not configured",
        )

    if not provided or not secrets.compare_digest(
        provided.encode(),
        expected.encode(),
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid or missing API key",
        )
