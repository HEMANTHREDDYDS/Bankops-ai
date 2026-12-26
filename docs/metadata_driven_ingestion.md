# Phase 8 — Metadata-Driven Ingestion

## Objective

Implement a configurable, quality-gated banking ingestion framework
with persistent audit evidence, replay protection, quarantine and
controlled recovery.

## Implemented components

- Metadata registry covering eight banking entities
- Dependency-aware ingestion planning
- Manifest and SHA-256 integrity validation
- Dynamic schema resolution covering 71 fields
- Persistent Delta audit lifecycle simulation
- Batch fingerprinting and sequential replay protection
- Insert-only Bronze ingestion using Delta MERGE
- Persistent quarantine records and JSONL evidence
- Controlled partial-commit recovery
- Persistent-state integration validation

## Verified results

| Metric | Result |
|---|---:|
| Bronze entities | 8 |
| Bronze records | 23,251 |
| Schema fields | 71 |
| Source-target mismatches | 0 |
| Duplicate primary keys | 0 |
| Transaction amount | GBP 4,974,767.27 |
| Bronze replay inserts | 0 |
| Quarantine scenarios detected | 8/8 |
| Quarantined records | 9 |
| Missing records recovered | 6,000 |
| Recovery success rate | 100% |
| Observed recovery duration | 8.014 seconds |
| Recovery financial discrepancy | GBP 0.00 |

## Operational safety

- Synthetic banking data only
- No unrestricted overwrites or deletes
- Insert-only bootstrap ingestion
- Existing conflicting target records block publication
- Recovery experiments isolated from Bronze
- Original Bronze Delta version verified unchanged

## Current limitations

- Single-writer bootstrap ingestion
- No cross-table atomic transaction
- Local ingestion engine remains a dry-run planner
- Live Bronze ingestion runs through Databricks notebooks
- Audit and quarantine simulations are not fully integrated
  into the live ingestion lifecycle
- Recovery is manually approved and executed
- Recovery duration is one controlled experimental observation,
  not a production SLA
- No concurrent-writer idempotency guarantee
- CDC records are stored but not yet applied to customer state

## Evidence

- evidence/phase_08_integration_results.json
- evidence/phase_08_recovery_results.json
- databricks/notebooks/phase_08_ingestion/
