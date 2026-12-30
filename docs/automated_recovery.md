# Automated Recovery and Runbooks

## Architecture

The recovery framework selects allowlisted runbooks,
evaluates safety policies and generates controlled recovery plans.

The Databricks execution engine performs authorized synthetic
recovery experiments and validates the resulting datasets.

## Implemented capabilities

- Configuration-driven recovery runbook registry
- Deterministic recovery action selection
- Dry-run execution planning
- Simulated high-risk approval controls
- Restricted recovery targets
- Manual operational recommendations
- Duplicate transaction recovery
- Missing amount recovery
- Invalid account reference recovery
- Missing record replay
- Financial reconciliation recovery
- Idempotent Delta publication
- Post-recovery validation

## Execution results

- Registered runbooks: 10
- Recovery scenarios: 5
- Successful recoveries: 5
- Recovery success rate: 100.0%
- High-risk actions blocked without approval: 3
- Affected record occurrences: 9
- Recovered sandbox records: 500
- Duplicate recovered records: 0
- Replay insertions: 0
- Financial difference: 0 pence

## Safety

All executions use isolated synthetic datasets.
Approval is simulated rather than authenticated human approval.
Operational settlement actions remain recommendations only.
Original source table versions are preserved.

The recovered records are five copies of a trusted 100-record
sample, representing independent recovery experiments.

## Evidence

- [Runbook registry](evidence/phase_20_runbook_results.json)
- [Execution plan](evidence/phase_20_execution_plan.json)
- [Recovery results](evidence/phase_20_recovery_results.json)
