# BankOps AI - Infrastructure Architecture

## Overview

BankOps AI uses Databricks Unity Catalog and Delta Lake
as its central data infrastructure.

Infrastructure is managed through YAML configuration
and the Databricks Python SDK.

## Unity Catalog

Catalog: bankops

| Schema | Purpose |
|---|---|
| bronze | Raw source data |
| silver | Validated and transformed data |
| gold | Business analytics and reporting |
| quarantine | Invalid and rejected data |
| monitoring | Pipeline health and operational metrics |
| governance | Data contracts and security policies |
| incidents | Incident investigation and recovery |

## Managed Volumes

- bronze.landing
- bronze.archive
- bronze.checkpoints
- bronze.schema_registry
- quarantine.rejected_files
- monitoring.pipeline_logs
- governance.contracts
- incidents.evidence

## Infrastructure Capabilities

- Configuration-driven provisioning
- Secure Databricks SDK authentication
- Dry-run execution
- Resource existence validation
- Metadata drift detection
- Managed volume type validation
- JSON validation reports
- Non-destructive provisioning
- Automated unit testing
- Delta MERGE duplicate prevention
- Managed volume read/write validation

## Verified Results

- Configured resources: 16
- Healthy resources: 16
- Missing resources: 0
- Detected metadata drift: 0
- Unit tests passed: 24
- Delta test records: 3
- Duplicate records: 0
- Ruff validation: Passed
- Dependency validation: Passed

## Safety Controls

Provisioning defaults to dry-run mode.

Creating missing resources requires explicit apply mode.
Deletion and overwrite operations are disabled.

## Current Limitations

- Live apply-mode idempotency has not been tested.
- Permission drift and unexpected resources are not yet checked.
- Continuous execution depends on available compute quotas.
- All banking records used so far are synthetic.
