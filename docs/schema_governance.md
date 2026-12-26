# Phase 11 - Schema Enforcement and Evolution

## Objective

Protect banking ingestion pipelines against incompatible
schema changes while allowing controlled and approved
additive schema evolution.

## Architecture

Incoming Banking Data
-> Versioned Schema Contract
-> Raw Payload Validation
-> Schema Compatibility Classification
-> Approval and Publication Gate
-> Protected Delta Target
-> Financial Reconciliation

Rejected data is routed to quarantine with governance evidence.

## Schema Enforcement Results

| Metric | Result |
|---|---:|
| Original contract fields | 10 |
| Compatible schema tests | 2 |
| Schema drift scenarios detected | 8 |
| Breaking changes detected | 6 |
| Additive changes detected | 2 |
| Invalid JSON scenarios detected | 8 |
| Total failure scenarios detected | 16 |
| Invalid DataFrame publications blocked | 8 |
| Valid transactions published | 1,000 |
| Replay inserts | 0 |
| Financial discrepancy | GBP 0.00 |

Validated transaction amount: GBP 490,093.61.

## Controlled Schema Evolution

Contract version 1.0.0 evolved to version 1.1.0
through an explicitly approved ALTER TABLE operation.

| New field | Type | Nullable |
|---|---|---|
| device_id | STRING | Yes |
| fraud_score | DOUBLE | Yes |

The original ten transaction fields were preserved.

## Backward Compatibility

| Metric | Result |
|---|---:|
| Historical records preserved | 1,000 |
| New contract records inserted | 200 |
| Legacy contract records inserted | 100 |
| Final target records | 1,300 |
| Records with null optional fields | 1,100 |
| Records with populated optional fields | 200 |
| Duplicate primary keys | 0 |
| Replay inserts | 0 |

Older producers remain supported through explicit
adaptation to the evolved target schema.

## Unauthorized Change Protection

Six scenarios were rejected:

1. Unapproved additional column.
2. Missing required currency column.
3. Incompatible amount data type.
4. Incompatible fraud score data type.
5. Unknown contract version.
6. Fraud score outside the accepted range.

All six rejected batches were preserved in quarantine.

The 1,200 quarantined record occurrences represent
six experiments containing 200 records each.
They are not 1,200 unique failed transactions.

## Governance

- Simulated manual schema approval.
- Versioned transaction contracts.
- Explicit schema evolution.
- Persistent governance audit table.
- Twelve governance events recorded.
- Quarantine manifest and record-count validation.
- Original Bronze and previous experiment protection.

## Financial Reconciliation

| Metric | Amount |
|---|---:|
| Expected transaction amount | GBP 610,771.54 |
| Actual transaction amount | GBP 610,771.54 |
| Financial discrepancy | GBP 0.00 |

Amounts represent synthetic transaction values,
not actual banking revenue or settled funds.

## Combined Results

- 22 out of 22 injected failure scenarios detected.
- Zero duplicate primary keys in protected targets.
- Zero financial discrepancy.
- Original Bronze table version unchanged.
- Both notebook validations passed.

## Limitations

- Synthetic banking data only.
- Isolated experimental Delta tables and contracts.
- Approval is simulated, not a production approval workflow.
- Single-writer execution.
- Raw JSON validation is separate from the publication gate.
- Optional columns must be present in v1.1.0 batches,
  although their values may be null.
- Legacy producer compatibility was demonstrated.
- Compatibility with all downstream consumers was not tested.
- Governance and schema evolution are not yet integrated
  into the existing Auto Loader pipeline.
- Local automated tests validate saved execution evidence
  rather than independently executing cloud pipelines.

## Evidence

- docs/evidence/phase_11_schema_enforcement_results.json
- docs/evidence/phase_11_schema_evolution_results.json

## Versioned Contracts

- contracts/versions/transactions/transactions_v1.0.0.json
- contracts/versions/transactions/transactions_v1.1.0.json

These are experimental contract versions. The original
banking entity contract remains unchanged.

## Status

PASS
