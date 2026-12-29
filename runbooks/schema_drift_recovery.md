# BankOps AI - Schema Drift Recovery Runbook

## Purpose

Define a controlled recovery procedure for unexpected
schema changes in banking data pipelines.

## Incident Triggers

- Missing mandatory columns
- Unexpected source fields
- Incompatible data types
- Invalid JSON payloads
- Unauthorized schema evolution

## Recovery Procedure

1. Detect and classify the schema change.
2. Block invalid records from trusted tables.
3. Preserve original payloads for investigation.
4. Compare incoming data against the active contract.
5. Assess downstream pipeline dependencies.
6. Obtain approval before modifying the schema.
7. Reprocess validated records.
8. Verify record counts and financial reconciliation.
9. Record recovery actions in the governance audit.

## Recovery Acceptance Criteria

- Zero duplicate primary keys.
- Zero financial discrepancy.
- No unauthorized schema modifications.
- Original Bronze data remains protected.
- Complete recovery audit trail.

## Implementation Status

Schema enforcement and controlled evolution: completed.
Automated rescued data recovery: planned for Phase 12.
