# BankOps AI

### Agentic AI-Powered Banking Data Reliability and Operations Intelligence

BankOps AI is an end-to-end synthetic banking platform designed
to demonstrate reliable data engineering, pipeline observability,
incident investigation and safety-gated recovery recommendations.

**Deployed on Databricks Apps with live Unity Catalog integration.**

## Application Preview

![BankOps AI Dashboard](screenshots/live/01_live_banking_overview.png)

[View deployed application](https://bankops-ai-7474650585809222.aws.databricksapps.com)
— Databricks authorization required.

[View all dashboard screenshots](screenshots/live/)

## Verified Project Results

| Metric | Result |
|---|---:|
| Automated tests passed | 866 |
| Largest generated dataset | 2,316,305 records |
| Distributed transaction benchmark | 1,000,000 transactions |
| Live banking transactions | 10,000 |
| Latest recorded quality score | 100% |
| End-to-end API requests validated | 14 |
| Hosted dashboard pages verified | 6 |
| Unauthorized recovery executions | 0 |

The scalability benchmarks use controlled synthetic workloads.
The latest monitoring run contains two recorded freshness alerts.

## System Architecture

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

## Technology Stack

| Layer | Technologies |
|---|---|
| Data generation | Python, Faker, YAML |
| Data engineering | PySpark, Spark SQL, Delta Lake |
| Ingestion | Auto Loader, Structured Streaming, CDC |
| Governance | Unity Catalog, schema enforcement |
| Orchestration | Databricks Workflows |
| Agentic AI | LangGraph, Databricks Foundation Models |
| Knowledge retrieval | Semantic embeddings, RAG |
| Tool integration | Model Context Protocol |
| Backend | FastAPI, REST APIs |
| Frontend | Streamlit |
| Deployment | Databricks Apps |
| Validation | Pytest, Ruff, financial reconciliation |

## Key Capabilities

- Metadata-driven ingestion and idempotent processing.
- Quality-gated Bronze, Silver and Gold pipelines.
- Schema evolution, quarantine and controlled recovery.
- Distributed reconciliation and scalability benchmarking.
- Pipeline monitoring, SLA alerts and incident management.
- Specialist AI investigations and recovery policy enforcement.
- Historical incident memory and evidence-grounded RAG.
- Live SQL-backed banking analytics and incident investigation.

## Run the Historical Demo Locally

With a configured Python environment, run:

    python -m pip install -r deployment/requirements.txt
    python -m frontend.launch

The historical demonstration does not require live Databricks access.

## Databricks Workflow Orchestration

![Databricks Medallion Validation Workflow](screenshots/orchestration/01_workflow_dag.png)

Successful orchestrated Bronze, Silver and Gold validation with task dependency management and finalization.

## Documentation

- [System architecture](docs/system_architecture.md)
- [Live Unity Catalog integration](docs/live_unity_catalog.md)
- [Cloud deployment](docs/cloud_deployment.md)
- [Release validation](docs/release_validation.md)
- [Learning journal](docs/learning_journal.md)
- [Implementation history](IMPLEMENTATION_HISTORY.md)
- [Experiment evidence](docs/evidence/)

## Safety and Limitations

This project uses synthetic banking data only. The hosted application
has read-only table permissions and cannot execute recovery actions.
Live investigations use deterministic LangGraph orchestration;
saved LLM-assisted RAG assessments remain historical and require
human review.

Databricks Free Edition compute availability limits apply.
This is an engineering portfolio project, not a production-certified
financial system.
