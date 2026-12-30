# BankOps AI REST API

## Architecture

FastAPI exposes banking metrics, incident management,
historical evidence, LangGraph investigations and
advisory recovery recommendations.

## Validated results

| Metric | Result |
|---|---:|
| Application endpoints | 9 |
| Validated HTTP requests | 17 |
| Successful requests | 10 |
| Rejected requests | 7 |
| Unauthorized recoveries | 0 |

## Security

- Header-based API key authentication
- Fail-closed authentication configuration
- Constant-time secret comparison
- Incident identifier validation
- Bounded retrieval requests
- Read-only synthetic evidence
- No recovery execution endpoint

## Local execution

Generate an environment-specific key without printing it:

    export BANKOPS_API_KEY="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"

Start the local server:

    python -m uvicorn backend.api:app --host 127.0.0.1 --port 8000

Swagger documentation:

    http://127.0.0.1:8000/docs

## Limitations

The API uses versioned synthetic evidence rather than live
Databricks queries. Investigations are deterministic and advisory.
RAG results are previously recorded experiments.

The shared API key is intended for local demonstration.
Production authentication, identity management, TLS termination
and rate limiting remain outside this implementation.

## Validation

    python -m backend.demo_api

The recorded HTTP experiment uses FastAPI TestClient.
