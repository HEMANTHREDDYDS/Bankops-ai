# Phase 13 - Structured Streaming

## Implemented capabilities

- Spark Structured Streaming and micro-batch processing
- AvailableNow execution on serverless compute
- Streaming transformations and transaction classification
- Event-time and processing-time monitoring
- Persistent checkpoint recovery
- Stateful deduplication
- Event-time watermarks
- Tumbling window aggregation
- Late-event quarantine and controlled batch recovery
- Financial reconciliation and replay protection

## Verified results

| Metric | Result |
|---|---:|
| Streaming transactions | 350 |
| Nonempty micro-batches | 4 |
| Watermark delay | 10 minutes |
| Tumbling window duration | 5 minutes |
| Stateful raw record occurrences | 8 |
| Duplicate occurrences removed | 1 |
| Streaming accepted records | 6 |
| Quarantined late records | 1 |
| Recovered late records | 1 |
| Final reconciled records | 7 |
| Finalized streaming windows | 3 |
| Financial difference (pence) | 0 |

## Operational design

Micro-batch record counts are recovered from committed Delta
table history when live streaming progress metrics are unavailable.

Stateful deduplication and window aggregation use separate
checkpoints. Excessively late records are recovered through
independent batch reconciliation rather than modifying
finalized streaming windows.

These experiments use synthetic transactions and isolated
test tables. The original Bronze tables remain unchanged.
AvailableNow represents triggered streaming, not an always-on feed.

## Evidence

- [Streaming fundamentals](evidence/phase_13_streaming_results.json)
- [Stateful streaming](evidence/phase_13_stateful_results.json)
