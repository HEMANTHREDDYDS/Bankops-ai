
# BankOps AI - Business Requirements

## 1. Business Overview

NovaBank is a fictional banking organisation operating
multiple financial services.

Its data infrastructure processes customer information,
account balances, transactions, card payments, loans,
and financial settlement records.

## 2. Business Problems

- Duplicate financial transactions
- Missing transaction records
- Delayed financial reporting
- Failed data pipelines
- Unexpected schema changes
- Missed scheduled jobs
- Incorrect financial reconciliation
- Manual production incident investigation
- Repeated operational failures
- Lack of end-to-end data lineage

## 3. Business Objectives

- Improve data accuracy and completeness.
- Reduce manual production support.
- Detect pipeline failures automatically.
- Identify root causes using operational evidence.
- Prevent incorrect financial report publication.
- Automate approved recovery procedures.
- Maintain complete operational audit trails.
- Measure engineering time savings.

## 4. Functional Requirements

FR-001: Support batch data ingestion.
FR-002: Support incremental data ingestion.
FR-003: Support streaming transactions.
FR-004: Support change data capture.
FR-005: Detect duplicate records.
FR-006: Detect missing records.
FR-007: Detect schema changes.
FR-008: Monitor pipeline execution.
FR-009: Detect missed scheduled jobs.
FR-010: Perform financial reconciliation.
FR-011: Generate operational incidents.
FR-012: Investigate incidents using AI agents.
FR-013: Execute approved recovery runbooks.
FR-014: Validate recovered data.
FR-015: Maintain incident history.
FR-016: Provide an operations command centre.
FR-017: Support controlled failure injection.
FR-018: Track operational performance metrics.

## 5. Non-Functional Requirements

- Reliability
- Scalability
- Maintainability
- Security
- Auditability
- Observability
- Idempotency
- Reproducibility
- Fault tolerance
- Data privacy

## 6. Security Requirements

- Use synthetic banking data only.
- Never expose credentials.
- Restrict agent permissions.
- Require approval for high-risk recovery.
- Maintain an audit trail for recovery actions.
- Prevent unrestricted financial data modification.

## 7. Project Scope

This project is a production-inspired prototype,
not a certified banking production system.
