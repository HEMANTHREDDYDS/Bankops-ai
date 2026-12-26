# BankOps AI - Metadata-Driven Ingestion Architecture

## Objective

Build a reusable, configuration-driven banking ingestion
framework that supports multiple source systems and ingestion
strategies without duplicating pipeline implementation.

## Configuration Sources

- configs/project.yaml: project-wide policies.
- configs/sources.yaml: seven banking source feeds.
- configs/landing.yaml: landing storage configuration.
- contracts/banking_entities.yaml: eight entity contracts.
- configs/ingestion.yaml: ingestion execution policies.

## Supported Banking Entities

1. Branches
2. Customers
3. Accounts
4. Transactions
5. Card payments
6. Loans
7. Settlements
8. Customer changes

Branches are treated as reference data.

## Execution Strategy

The initial implementation uses bootstrap batch ingestion
for all eight entities.

Incremental processing, streaming and CDC application will
be implemented in subsequent project phases.

## Ingestion Lifecycle

1. Discover a completed landing batch.
2. Validate the manifest and success marker.
3. Resolve source metadata and entity dependencies.
4. Verify file checksums and schema compatibility.
5. Read source records using explicit schemas.
6. Validate record counts and data quality.
7. Check previous ingestion state.
8. Write accepted records to Bronze Delta tables.
9. Record rejected data and failure evidence.
10. Publish ingestion audit metrics.

## Dependency Management

Reference data and customers must be available before accounts.

Accounts must be available before transactions and card payments.

Card payments must be available before settlements.

Customer changes are captured as raw CDC events before
later application to customer state.

## Safety Principles

- Synthetic banking data only.
- Dry-run execution by default.
- No unrestricted overwrite or deletion.
- Explicit schema enforcement.
- Quality-controlled publication.
- Duplicate batch prevention.
- Auditable ingestion decisions.
- Recovery disabled until explicitly implemented and approved.

## Transaction Boundaries

Individual Delta table writes are atomic.

A complete multi-table ingestion batch is not assumed to be
one atomic transaction.

Audit state and reconciliation will support detection and
recovery of partially completed ingestion runs.

## Current Implementation Status

Phase 8.1 defines architecture and configuration policies.

Runtime ingestion, audit persistence, quality enforcement,
idempotency and recovery are not yet implemented.
