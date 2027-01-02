# BankOps AI

## Autonomous Banking Data Reliability Platform

BankOps AI is a production-inspired banking data engineering and Agentic AI platform designed to improve data reliability, pipeline observability, incident investigation and controlled automated recovery.

## Business Problem

Banking data platforms face operational challenges including duplicate transactions, missing records, schema drift, pipeline failures, missed schedules, reconciliation mismatches and delayed financial reporting.

BankOps AI aims to address these challenges through intelligent monitoring, automated validation, root cause analysis and policy-controlled recovery.

## Project Objectives

- Build an end-to-end banking Lakehouse using Databricks.
- Implement batch, incremental, streaming and CDC pipelines.
- Detect data quality and production incidents.
- Automate financial reconciliation.
- Investigate failures using specialized AI agents.
- Execute approved recovery runbooks.
- Validate data integrity before downstream publication.
- Measure operational time savings through controlled experiments.

## Technology Stack

Python, PySpark, SQL, Databricks, Delta Lake, Unity Catalog, Lakeflow, MLflow, LangGraph, Ollama, MCP, PostgreSQL, FastAPI, Streamlit, Docker and GitHub Actions.

## Architecture

Banking Sources → Data Ingestion → Bronze → Silver → Gold → Observability → Agentic AI → Operations Command Centre.

## Project Status

Under active development.

Current milestone: Phase 1 — Enterprise Architecture and Project Foundation.

## Data Privacy

All banking data used in this project is synthetic. This project does not connect to real banking accounts or production financial systems.

## Disclaimer

BankOps AI is an educational, production-inspired prototype. It is not a certified banking production system. Performance and reliability claims will be supported by measured experiments as development progresses.
## Verified Engineering Milestones

| Metric | Verified Result |
|---|---:|
| Synthetic banking records | 2,316,305 |
| Financial transactions | 1,000,000 |
| Banking entities | 8 |
| Generation and validation time | 27.97 seconds |
| Generation throughput | 133,224 records/second |
| End-to-end local throughput | 82,811 records/second |
| Peak process memory | 7.10 GiB |
| Automated unit tests | 580 passing |
| Unified data quality checks | 10 |
| Controlled failure scenarios | 15 |
| Tested failure detection rate | 100% |
| Development records uploaded to Databricks | 23,251 |
| Remote files verified | 9 |

### Performance Engineering

BankOps AI includes reproducible benchmarking across
four synthetic dataset profiles, isolated worker processes,
resource safety policies, memory profiling and automated
scalability analysis.

The largest local benchmark generated and validated
over 2.3 million synthetic banking records, including
one million transactions, in approximately 28 seconds.

These results measure local Python generation and
validation, not distributed Spark ingestion performance.

- [Performance benchmark report](docs/performance_benchmarks.md)
- [Machine-readable evidence](docs/evidence/scalability_results.json)
- [Banking data model](docs/banking_data_model.md)
- [Data generation framework](docs/data_generation.md)

## Distributed Spark Processing

BankOps AI includes distributed banking analytics and
financial reliability experiments implemented in Databricks.

Verified milestones:

- One million synthetic transactions benchmarked with Spark.
- 900,000 successful transactions aggregated and reconciled.
- 115 distributed data quality checks passed.
- Eight controlled data quality incidents detected.
- Six controlled financial incidents detected.
- 76.34% reduction in maximum partition concentration.
- 99.6% reduction in join input through pre-aggregation.
- Zero financial discrepancies in reconciliation experiments.

The million-transaction benchmark is a warm synthetic query
experiment, not a production ingestion throughput measurement.

[Technical report](docs/spark_distributed_processing.md)

## Phase 8 — Metadata-Driven Ingestion

- Ingested 23,251 synthetic banking records across eight Delta tables.
- Reconciled GBP 4,974,767.27 in transaction amounts.
- Verified zero duplicate inserts during sequential batch replay.
- Detected eight controlled data quality failure scenarios.
- Recovered 6,000 missing records in an isolated experiment
  with zero financial discrepancy.
- Observed recovery duration: 8.014 seconds.

[Implementation details](docs/metadata_driven_ingestion.md)

## Phase 9 - Full and Incremental Batch Ingestion

- Implemented full-snapshot replacement and incremental Delta MERGE.
- Validated 1,030 customers and 2,050 accounts.
- Recovered 20 late updates and ignored 10 stale updates.
- Reconciled persistent watermark after recovery.
- Achieved zero duplicate keys and zero financial discrepancy.
- Protected original Bronze tables.

See [Phase 9 documentation](docs/batch_ingestion.md).

## Phase 10 - Databricks Auto Loader

- Automatically ingested 10,000 transactions.
- Validated persistent checkpoint restart.
- Detected and removed 200 duplicate transactions.
- Prevented GBP 112,142.45 synthetic overstatement.
- Blocked two conflicting payload scenarios.
- Achieved zero financial discrepancy.

## Phase 11 - Schema Enforcement and Evolution

- Detected all 22 injected schema and payload failure scenarios.
- Implemented controlled contract evolution from v1.0.0 to v1.1.0.
- Preserved 1,000 historical transactions.
- Validated backward compatibility with legacy producers.
- Quarantined six unauthorized batches.
- Recorded 12 governance audit events.
- Reconciled 1,300 transactions with zero financial discrepancy.

## Auto Loader Schema Evolution

- Automatic schema inference and persistent schema tracking.
- Rescued data preservation and checkpoint recovery.
- 10 incompatible transactions quarantined and recovered.
- Zero duplicates and zero financial difference.

[Implementation details](docs/autoloader_schema_evolution.md)

## Structured Streaming

- Incremental Spark micro-batch processing.
- Stateful deduplication and event-time watermarks.
- Five-minute streaming window aggregation.
- Late-event quarantine and controlled recovery.
- Zero financial discrepancies and duplicate protected records.

[Implementation details](docs/structured_streaming.md)

## Change Data Capture

- Ordered Delta MERGE for INSERT, UPDATE and DELETE events.
- 205 customer CDC events applied and replay validated.
- Sequence tracking, tombstones and event fingerprinting.
- Out-of-order event protection and controlled recovery.
- Persistent CDC audit and quarantine evidence.

[Implementation details](docs/change_data_capture.md)

## Advanced Delta Lake Operations

- ACID transaction behavior and financial constraints.
- Delta versioning, time travel and controlled rollback.
- Change Data Feed and incremental replication.
- Streaming archival and checkpoint replay protection.
- Verified file compaction with zero financial discrepancies.

[Implementation details](docs/delta_lake_operations.md)

## Verified Medallion Data Layers

- 8 Bronze tables and 23,251 raw banking records.
- 8 Silver tables with zero baseline quality violations.
- 6 Gold tables supporting banking analytics.
- Controlled quarantine and financial reconciliation.
- 22 canonical Delta Lake tables across three layers.

[Implementation details](docs/medallion_pipeline.md)

## Pipeline Observability and Incident Detection

- Persistent data quality and freshness monitoring.
- Operational SLA monitoring and incident classification.
- Controlled failure detection and replay protection.
- Delta-based incident registry.

See [Pipeline Observability](docs/pipeline_observability.md).

## Incident Management and Root Cause Analysis

- Persistent incident lifecycle and audit history.
- Validated state transitions and incident reopening.
- Root cause hypotheses and financial impact assessment.
- Incident correlation and safe recovery recommendations.

See [Incident Management](docs/incident_management.md).

## Workflow Orchestration and Scheduling

- Databricks Lakeflow Jobs with dependent serverless tasks.
- Automatic retries and controlled failure handling.
- Workflow recovery and persistent execution monitoring.
- Configurable daily scheduling.

See [Workflow Orchestration](docs/workflow_orchestration.md).

## Automated Recovery and Runbooks

- Configuration-driven recovery runbook selection.
- Dry-run planning and simulated approval protection.
- Controlled synthetic recovery execution.
- Financial reconciliation and replay protection.

See [Automated Recovery](docs/automated_recovery.md).

## Agentic AI Investigation Platform

- LangGraph orchestration with seven specialist agent roles.
- Databricks-hosted GPT-OSS 20B integration.
- Evidence-based incident investigation.
- Deterministic recovery policy and governance controls.
- Model response validation and human review.

See [Agentic AI Architecture](docs/agentic_ai_architecture.md).

## Incident Memory and Retrieval-Augmented Generation

- Persistent semantic incident memory with 25 knowledge documents
- Databricks embeddings with 1,024 dimensions
- 100% Hit@3 across 10 curated retrieval queries
- LangGraph RAG-assisted incident investigation
- Evidence citation validation and human-review safeguards

See [Incident Memory](docs/incident_memory.md).

## Model Context Protocol

- Six standardized banking MCP tools
- Local MCP client-server communication
- Historical incident and runbook retrieval
- LangGraph context integration
- Read-only and advisory-only recovery safeguards

See [MCP Integration](docs/mcp_integration.md).

## FastAPI Backend

- Nine application endpoints for banking operations
- API key authentication and request validation
- LangGraph investigation and historical RAG integration
- Safety-gated recovery recommendations
- Seventeen validated HTTP requests

See [Backend API](docs/backend_api.md).

## BankOps AI Dashboard

- Six interactive Streamlit dashboard sections
- Authenticated FastAPI integration
- Banking and pipeline monitoring
- LangGraph investigations and historical RAG evidence
- Advisory-only recovery recommendations

Launch locally using `python -m frontend.launch`.

See [Dashboard Documentation](docs/dashboard.md).

## Cloud Deployment and Dashboard

BankOps AI is deployed on Databricks Apps.

![BankOps AI Banking Overview](screenshots/01_banking_overview.png)

[View dashboard screenshots](screenshots/)

[Deployment documentation](docs/cloud_deployment.md)

## Live Unity Catalog Integration

BankOps AI connects directly to governed Databricks tables using read-only application permissions.

![Live banking dashboard](screenshots/live/01_live_banking_overview.png)

[Live integration documentation](docs/live_unity_catalog.md)
