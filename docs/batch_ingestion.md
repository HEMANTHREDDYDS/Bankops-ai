# Phase 9 - Full and Incremental Batch Ingestion

## Full Batch Ingestion

- Initial customers: 1,000
- Final customers: 1,030
- New customers: 50
- Updated customers: 100
- Removed customers: 20
- Invalid snapshots blocked: 4
- Duplicate records: 0

## Incremental Batch Ingestion

- Initial accounts: 2,000
- Incoming changes: 180
- New accounts: 50
- Regular updates: 100
- Late updates recovered: 20
- Stale updates ignored: 10
- Final accounts: 2,050
- Watermark lookback: 48 hours
- Duplicate records: 0
- Reconciled balance: GBP 11,551,763.14
- Financial discrepancy: GBP 0.00

## Controlled Failure Recovery

A failure was simulated after Delta MERGE committed
but before the persistent watermark advanced.

- Failure detected: PASS
- Recovery inserts: 0
- Recovery updates: 0
- Replay inserts: 0
- Replay updates: 0
- Original Bronze protection: PASS

## Serverless Compatibility

Unsupported REFRESH TABLE operations were removed.
The corrected five-cell notebook passed validation.

Notebook-specific Ruff configuration recognizes
Databricks runtime variables while retaining F821 checks.

## Limitations

- Synthetic data and isolated sandbox tables.
- Single-writer execution.
- Separate data and watermark transactions.
- Arrivals outside the lookback require backfill.
- Incremental deletions are not implemented.
- No production exactly-once or SLA guarantee.

## Final Status

PASS
