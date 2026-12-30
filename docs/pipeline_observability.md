# Pipeline Observability and Incident Detection

## Architecture

The observability framework monitors banking data quality,
source freshness, financial reconciliation and operational SLA breaches.

Quality checks and health results are persisted in the monitoring schema.
Detected incidents are registered in a managed Delta table.

## Validated capabilities

- Persistent quality and freshness monitoring
- Pipeline health classification
- Settlement SLA monitoring
- Incident severity classification
- Controlled failure detection
- Run-scoped incident replay protection
- Original source data preservation

## Execution evidence

- Registered incident groups: 10
- Controlled scenarios: 5
- Detected scenarios: 5
- Detection rate: 100.0%
- Duplicate incidents: 0
- Replay insertions: 0
- Experimental settlement SLA: 48 hours

## Safety

All experiments use synthetic banking data.
Controlled failures are restricted to temporary DataFrames.
Original source tables are preserved.

Monitoring is executed on demand; continuous orchestration and
automated incident recovery are separate implementation stages.

## Evidence

- [Monitoring results](evidence/phase_17_monitoring_results.json)
- [Incident results](evidence/phase_17_incidents_results.json)
