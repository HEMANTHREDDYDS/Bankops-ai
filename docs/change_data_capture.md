# Phase 14 - Change Data Capture

## Implemented capabilities

- Ordered customer CDC processing
- Delta MERGE with INSERT, UPDATE and logical DELETE
- Before and after snapshot validation
- Per-customer sequence tracking
- Deletion tombstones
- Idempotent CDC replay
- Event fingerprinting
- Duplicate and conflicting event detection
- Missing predecessor detection
- Stale sequence protection
- Quarantine, audit logging and controlled recovery

## Verified results

| Metric | Result |
|---|---:|
| Initial customers | 1000 |
| CDC events applied | 205 |
| INSERT events | 50 |
| UPDATE events | 131 |
| DELETE events | 24 |
| Current customers after baseline CDC | 1026 |
| Replayed CDC events | 205 |
| Events eligible during replay | 0 |
| Controlled event attempts | 9 |
| Applied controlled events | 4 |
| Quarantined attempts | 4 |
| Duplicate events skipped | 1 |
| Recovered events | 2 |
| Current customers after recovery | 1025 |
| Deletion tombstones after recovery | 25 |
| Duplicate primary keys | 0 |
| Missing records | 0 |
| Unexpected records | 0 |

## Design considerations

Multiple changes for a customer are processed in sequence order.
Deletion tombstones prevent stale events from resurrecting customers.

The controlled recovery experiment uses an explicit predecessor
sequence in its test-event envelope. The original source contract
remains unchanged.

State and audit updates are separate Delta operations. Additional
transactional recovery design is required before production deployment.

All experiments use isolated synthetic data. Original Bronze tables
and the previously reconstructed CDC state remain unchanged.

## Evidence

- [CDC MERGE results](evidence/phase_14_cdc_merge_results.json)
- [CDC recovery results](evidence/phase_14_cdc_recovery_results.json)
