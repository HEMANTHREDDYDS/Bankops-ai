# Workflow Orchestration and Scheduling

## Architecture

BankOps AI uses Databricks Lakeflow Jobs to orchestrate
the validation of Bronze, Silver and Gold banking tables.

The workflow contains four dependent tasks:

1. Bronze validation
2. Silver validation
3. Gold validation
4. Workflow finalization

## Validated capabilities

- Serverless workflow execution
- Parameterized reusable notebook tasks
- Dependency management
- Automatic retry
- Controlled workflow failure
- Downstream execution protection
- Failure finalization
- Recovery through a clean workflow rerun
- Persistent Delta workflow audit

## Execution results

- Successful baseline tasks: 4
- Controlled Silver task retries: 1
- Recovered tasks: 4
- Workflow runs validated: 3
- Persistent task audit records: 11
- Successful audit records: 9
- Failed audit records: 2
- Duplicate audit records: 0

## Schedule and safety

The daily schedule is configured for 08:00 UTC and remains paused
to conserve Databricks Free Edition compute resources.

The workflow validates existing synthetic banking tables.
It does not automatically ingest new data or perform destructive recovery.

The audit registry stores the latest status per task and workflow run,
while retry attempts are verified using the Databricks Jobs API.

## Evidence

- [Successful workflow](evidence/phase_19_success.json)
- [Controlled failure](evidence/phase_19_controlled_failure.json)
- [Workflow recovery](evidence/phase_19_recovery.json)
- [Persistent audit](evidence/phase_19_workflow_audit.json)
