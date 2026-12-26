# Phase 10 - Databricks Auto Loader

## Objective

Implement automatic incremental file discovery,
persistent checkpointing and business-level
duplicate transaction protection.

## Architecture

Synthetic Banking Source
-> Unity Catalog Landing Volume
-> Auto Loader (cloudFiles)
-> AvailableNow Trigger
-> Delta Raw Target
-> Business-Key Validation
-> Insert-Only Delta MERGE
-> Protected Target
-> Financial Reconciliation

## Technology

- Databricks Free Edition Serverless
- PySpark Structured Streaming
- Auto Loader cloudFiles
- Unity Catalog Volumes
- Delta Lake
- Persistent checkpoints
- Explicit transaction schemas

## Initial File Ingestion

| Metric | Result |
|---|---:|
| First file | 4,000 |
| Second file | 3,500 |
| Third file | 2,500 |
| Total transactions | 10,000 |
| Replay records ingested | 0 |
| Duplicate primary keys | 0 |
| Missing records | 0 |
| Unexpected records | 0 |
| Financial discrepancy | GBP 0.00 |

Total transaction value: GBP 4,974,767.27.

## Checkpoint Restart

The streaming query was restarted from a separate
notebook using the original persistent checkpoint.

- Restart duration: 3.902 seconds
- Previously processed records reingested: 0
- Source-to-target equality: PASS

## Business-Level Duplicate Protection

A separate synthetic experiment resent 200 existing
transactions using a different filename.

| Metric | Result |
|---|---:|
| Original transactions | 1,000 |
| Resent transactions | 200 |
| Raw target records | 1,200 |
| Duplicate records removed | 200 |
| Protected target records | 1,000 |
| Protected target duplicates | 0 |
| Business replay inserts | 0 |
| Conflicting payload scenarios blocked | 2 |

## Financial Impact

- Expected amount: GBP 490,093.61
- Unprotected amount: GBP 602,236.06
- Duplicate overstatement: GBP 112,142.45
- Protected amount: GBP 490,093.61
- Final discrepancy: GBP 0.00

## Reliability Controls

1. Persistent file-processing checkpoints.
2. Explicit input schemas.
3. Immutable source file assumptions.
4. Business-key validation.
5. Identical payload deduplication.
6. Conflicting payload detection.
7. Insert-only Delta MERGE.
8. Record-level and financial reconciliation.
9. Original Bronze table protection.

## Limitations

- Synthetic banking data only.
- Isolated experimental Delta tables.
- Single-writer execution.
- Small driver-generated source files.
- AvailableNow rather than continuous streaming.
- Restart tested after successful query termination.
- Unexpected mid-stream crash recovery not tested.
- Duplicate protection runs after raw ingestion.
- No production SLA or end-to-end exactly-once guarantee.

## Evidence

- docs/evidence/phase_10_autoloader_results.json
- docs/evidence/phase_10_recovery_results.json

## Status

PASS
