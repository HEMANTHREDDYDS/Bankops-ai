# BankOps AI - Banking Data Model

## Overview

BankOps AI implements a metadata-driven banking data model
for NovaBank, a fictional financial institution.

All operational banking records are synthetic.

The architecture supports future batch ingestion,
incremental processing, streaming, change data capture,
data quality monitoring and automated incident recovery.

## Banking Entities

| Entity | Primary Key | Initial Target |
|---|---|---:|
| Branches | branch_id | 20 |
| Customers | customer_id | 1,000 |
| Accounts | account_id | 2,000 |
| Transactions | transaction_id | 10,000 |
| Card Payments | payment_id | 5,000 |
| Loans | loan_id | 500 |
| Settlements | settlement_id | Event dependent |
| Customer Changes | event_id | Event dependent |

Initial planned base records: 18,520.

These are generation targets, not measured dataset volumes.

## Data Relationships

- Customers have multiple accounts.
- Branches have multiple accounts.
- Accounts have multiple transactions.
- Accounts have multiple card payments.
- Customers have multiple loans.
- Card payments can have settlement attempts.
- Customers can have multiple CDC events.

## Data Contracts

The central contract is:

contracts/banking_entities.yaml

The contract defines:

- Eight banking entities.
- 71 top-level fields.
- Six foreign key relationships.
- Primary keys and supported data types.
- Banking status definitions.
- CDC business keys and sequencing.

## Financial Precision

Financial amounts are stored as integer pence.

Python uses integers and Databricks uses BIGINT.

This avoids floating-point rounding errors in individual
financial amounts and settlement calculations.

## Validation Architecture

### Record-Level Validation

Pydantic models validate field types, monetary values,
supported statuses and CDC payload structures.

### Business Rules

Business validation includes:

- Customer age validation.
- Customer KYC requirements.
- Timestamp consistency.
- Transaction direction.
- Loan closure balance validation.
- Settlement amount consistency.

These are simplified NovaBank simulation policies.

### Referential Integrity

The integrity engine detects:

- Duplicate primary keys.
- Missing primary keys.
- Orphan foreign keys.
- Missing reference datasets.

### Financial Reconciliation

The reconciliation engine detects:

- Missing payment references.
- Duplicate completed settlements.
- Gross amount mismatches.
- Net amount mismatches.
- Currency mismatches.
- Invalid settlement fees.
- Settlements against unapproved payments.

## Change Data Capture

Customer CDC events contain:

- event_id: Unique event identifier.
- customer_id: Customer business key.
- event_sequence: Processing sequence.
- operation: INSERT, UPDATE or DELETE.
- before: Previous customer state.
- after: Updated customer state.
- event_timestamp: Source event timestamp.
- ingestion_timestamp: Ingestion timestamp.

Event identifiers support replay deduplication.

Business keys identify customer records.

Sequence values support ordered change processing.

## Metadata-Driven Delta Schemas

Python schema generation utilities are located in:

schema_tools/

Generated SQL is located in:

databricks/schemas/create_bronze_tables.sql

The generator produces eight non-destructive
Delta table creation statements from the YAML contract.

## Databricks Storage

Catalog: bankops

Schema: bronze

Eight banking tables have been created or confirmed.

Full physical schema verification is tracked separately.

Bronze tables permit nullable business fields so that
data quality failures can be identified downstream.

Raw-file retention and malformed-record handling will
be implemented during the ingestion phases.

## Source Configuration

Seven operational sources are configured.

Branches are treated as separate reference data.

Source metadata is validated against banking contracts,
including primary keys, formats, target tables,
watermarks, event timestamps and CDC metadata.

## Verified Engineering Results

- 105 automated tests passed.
- Test execution time: 0.54 seconds.
- 15 transaction validation experiments passed.
- Eight SQL table definitions generated.
- Eight Databricks banking tables confirmed.
- Seven source definitions validated.
- Zero source contract validation errors.
- Ruff checks passed.
- No broken Python package requirements.

## Current Limitations

- Synthetic banking data generation is the next phase.
- No production banking data is used.
- Full double-entry accounting is not implemented.
- Settlement reconciliation is record-based.
- Overdue and missing settlement monitoring is planned.
- Streaming and CDC processing are not implemented yet.
- Full production readiness has not been established.

## Next Phase

Phase 6 introduces reproducible synthetic banking data
generation, relational datasets, financial settlement
generation and controlled data quality failures.
