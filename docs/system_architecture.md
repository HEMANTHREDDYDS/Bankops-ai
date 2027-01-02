# BankOps AI System Architecture

```mermaid
flowchart TD
    A[Synthetic Banking Sources] --> B[Databricks Landing Volumes]
    B --> C[Bronze - Raw Data]
    C --> D[Silver - Validated Data]
    D --> E[Gold - Banking Analytics]

    F[Databricks Workflows] --> G[Pipeline Validation]
    D --> G
    E --> G
    G --> H[Persistent Monitoring]
    H --> I[Incident Registry]

    E --> J[Databricks SQL Warehouse]
    H --> J
    I --> J
    J --> K[FastAPI]
    K --> L[Streamlit Dashboard]

    K --> M[LangGraph Supervisor]
    M --> N[Specialist Agents]
    N --> O[Root Cause Assessment]
    O --> P[Safety-Gated Recovery Recommendations]
    Q[Historical Incident Memory and RAG] --> K
```

## Architecture responsibilities

- Synthetic data generation and contract validation.
- Batch, incremental, Auto Loader and CDC demonstrations.
- Delta Lake medallion architecture.
- Data quality, financial reconciliation and observability.
- Persistent incident management and root cause evidence.
- LangGraph specialist routing and advisory recovery.
- Historical semantic retrieval, RAG and read-only MCP tools.
- Live SQL-backed FastAPI and Streamlit dashboard.
- Dedicated Databricks Apps service principal with read-only access.

## Operational boundaries

All banking data is synthetic. Recovery execution is disabled in the deployed dashboard. Historical RAG assessments require human review. Workflow scheduling was validated in paused mode. Monitoring reads the latest recorded run. This is not a production-certified banking system.
