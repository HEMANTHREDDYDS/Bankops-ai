# BankOps AI - Synthetic Banking Data Generation

## Objective

Generate reproducible synthetic banking datasets for
NovaBank, a fictional financial institution.

The datasets support future batch ingestion, streaming,
CDC processing, financial reconciliation, data quality
monitoring and automated incident recovery.

## Technology

- Python
- NumPy
- Faker
- Pydantic
- YAML
- Pytest

## Reproducibility

The generator uses:

- Python instance-specific random generators.
- NumPy seeded random generators.
- Faker instance-specific seeds.
- Fixed reference timestamps.
- Configurable generation profiles.

The default random seed is 42.

Exact reproducibility depends on configuration,
library versions and generation order.

## Generation Profiles

| Profile | Planned Base Records |
|---|---:|
| Development | 18,520 |
| Integration | 185,050 |
| Performance | 925,100 |
| Scale | 1,850,200 |

Settlements and CDC events are additional records.

## Completed Generators

### Branches

- 20 synthetic branches.
- 20 UK cities.
- Unique deterministic branch identifiers.
- Zero integrity violations.

### Customers

- 1,000 synthetic customers.
- 1,000 unique customer identifiers.
- 1,000 unique reserved-domain email addresses.
- 912 active customers.
- 64 inactive customers.
- 24 suspended customers.
- 976 KYC-verified customers.
- Zero business rule violations.
- Zero integrity violations.

## Verified Engineering Results

- 179 automated tests passed.
- Test execution time: 0.84 seconds.
- Ruff checks passed.
- No broken Python dependencies.
- Reproducible generation verified.

## Privacy

All generated customer identities are synthetic.

Email addresses use the reserved example.com domain.

Generated records are excluded from GitHub.

## Current Limitations

- Records are currently generated in memory.
- Distributions are illustrative, not calibrated
  against real banking statistics.
- Account and transaction generators are pending.
- Dataset export and Databricks ingestion are pending.
- Larger complete dataset profiles remain untested.

## Next Steps

Implement accounts, transactions, card payments,
loans, settlements and customer CDC generation.

## Account Generation

- 2,000 synthetic banking accounts.
- 100% customer account coverage.
- Valid customer and branch foreign keys.
- Conditional account type and status sampling.
- Log-normal opening balance distributions.
- Zero temporal or referential integrity violations.

## Transaction Generation

- 10,000 synthetic banking transactions.
- 9,183 successful transactions.
- 709 failed transactions.
- 108 pending transactions.
- Five transaction types and five channels.
- Stateful account balance simulation.
- Insufficient funds and restricted account controls.
- Event-time and ingestion-time timestamps.
- Ingestion delays between 1 and 120 seconds.

## Financial Balance Replay

| Metric | Verified Synthetic Value |
|---|---:|
| Opening balances | GBP 11,192,431.51 |
| Successful credits | GBP 3,125,217.78 |
| Successful debits | GBP 1,036,505.65 |
| Closing balances | GBP 13,281,143.64 |
| Reconciliation difference | GBP 0.00 |
| Negative balance accounts | 0 |

## Phase 6.6 Validation Checkpoint

- 13,020 interconnected records validated.
- 245 automated tests passed in 1.13 seconds.
- Zero integrity violations.
- Zero financial balance replay issues.
- Ruff checks passed.
- No broken Python dependencies.

## Financial Simulation Limitations

Account statuses are treated as fixed during the
simulated transaction history.

Transfers are single-account events rather than
paired double-entry ledger postings.

Balance reconciliation is an internal replay check,
not reconciliation against an external bank ledger.

Card payment events will be simulated separately
and must not be added to core banking balances
without explicit ledger linkage.

## Card Payment Generation

- 5,000 synthetic card payment events.
- 100 synthetic merchants across 10 categories.
- 4,631 approved payments.
- 291 declined payments.
- 49 pending payments.
- 29 reversed payments.
- Gross attempted value: GBP 570,100.83.
- Approved payment value: GBP 526,377.65.
- Zero merchant mapping or integrity violations.

## Loan Portfolio Generation

- 500 synthetic loans across 393 borrowers.
- Four lending products.
- Customer eligibility and KYC validation.
- Fixed-rate amortisation using Decimal arithmetic.
- Integer-pence principal and outstanding balances.
- Interest rates represented in basis points.

| Metric | Verified Synthetic Value |
|---|---:|
| Total principal | GBP 42,209,846.04 |
| Outstanding principal | GBP 33,796,661.54 |
| Principal repaid | GBP 8,413,184.50 |
| Active loans | 385 |
| Closed loans | 109 |
| Defaulted loans | 6 |
| Defaulted outstanding principal | GBP 563,576.64 |

## Phase 6.8 Validation Checkpoint

- All 18,520 base records generated and validated.
- 337 automated tests passed in 1.60 seconds.
- Zero integrity violations.
- Zero business rule violations.
- Zero loan balance violations.
- Zero customer eligibility violations.
- Ruff checks passed.
- No broken Python dependencies.

## Limitations

Loan risk probabilities are fictional simulation parameters.
Amortisation uses an idealised repayment schedule.
No complete loan repayment ledger is implemented.
Card authorisations are not linked to core account balances.

## Financial Settlement Generation

Implemented synthetic merchant settlement processing,
exact integer-pence fee calculations, payment-to-settlement
reconciliation and operational SLA monitoring.

### Verified Settlement Results

| Metric | Result |
|---|---:|
| Eligible card payments | 4,631 |
| Settlement records | 4,526 |
| Completed settlements | 4,398 |
| Pending settlements | 82 |
| Failed settlements | 46 |
| Gross completed settlements | GBP 499,839.83 |
| Processing fees | GBP 7,497.67 |
| Net merchant settlements | GBP 492,342.16 |
| Financial reconciliation difference | GBP 0.00 |

### Operational Incidents

| Incident | Count |
|---|---:|
| Missing settlements | 85 |
| Settlement SLA breaches | 82 |
| Failed settlements | 46 |
| Total incidents | 213 |

Operational incidents are intentionally simulated.
They do not represent real banking incidents.

## Customer Change Data Capture

Implemented reproducible INSERT, UPDATE and DELETE
events with before-and-after snapshots, event sequencing,
event timestamps and ingestion timestamps.

### Verified CDC Results

| Metric | Result |
|---|---:|
| Baseline customers | 1,000 |
| INSERT events | 50 |
| UPDATE events | 131 |
| DELETE events | 24 |
| Total CDC events | 205 |
| Unique event IDs | 205 |
| Reconstructed customers | 1,026 |
| Customer reconciliation difference | 0 |
| Minimum ingestion delay | 1 second |
| Maximum ingestion delay | 300 seconds |

The CDC replay engine rejects duplicate events,
invalid sequences, stale events, incorrect snapshots
and invalid ingestion timestamps.

## Phase 6.10 Validation Checkpoint

- Eight banking entities generated.
- 23,251 synthetic banking records.
- 434 automated tests passed in 2.13 seconds.
- Zero referential integrity violations.
- Zero financial reconciliation differences.
- Zero customer count reconciliation differences.

## Current Limitations

CDC events are simulated rather than captured from
a production database transaction log.

Event sequences are generated within a single batch.
Persistent sequence management is not yet implemented.

Customer deletion events do not cascade into historical
financial records.

Settlement retries are covered by controlled tests,
but are not automatically generated.

Actual Databricks CDC ingestion and SCD Type 1 and
Type 2 processing will be implemented in later phases.

## Unified Dataset Generation and Quality Gate

Implemented a reusable generation pipeline covering all
eight synthetic banking entities.

Verified development profile results:

- 23,251 generated and validated records.
- 10 out of 10 quality checks passed.
- 100% check-level quality score.
- 1,026 reconstructed customers.
- 213 simulated settlement operational incidents.
- Local generation time: 0.176076 seconds.

The quality gate includes transaction balance
reconciliation, settlement reconciliation, schema
validation, referential integrity and CDC replay.

## Controlled Chaos Engineering

Implemented 15 deterministic data corruption scenarios
covering schema, completeness, financial consistency,
referential integrity, temporal rules and CDC reliability.

Verified results:

- 15 out of 15 expected failures detected.
- 100% scenario-level detection rate.
- Zero undetected scenarios.
- Zero validator execution errors.
- Original synthetic baseline preserved.
- 499 automated tests passed in 9.46 seconds.

Experiments operate on isolated synthetic dataset copies.
They do not modify production systems or Databricks tables.

Detection results apply only to the tested scenarios.

## Dataset Export and Cloud Landing Integration

Implemented quality-gated CSV and JSONL exports,
batch manifests, SHA-256 file verification,
authenticated Databricks Files API uploads,
dry-run execution and no-overwrite protection.

Verified development batch:

- Batch ID: 20261225T085103_b414d159a1a9
- Total banking records: 23,251
- Data files: 8
- Data bytes: 4,963,431
- Local export integrity: PASS
- Generation, validation and export: 0.339171 seconds
- Remote files verified: 9, including manifest
- Repeated upload status: ALREADY_COMPLETE
- Files uploaded during repeated execution: 0
- Existing files reused: 9
- Remote revalidation time: 6.633285 seconds
- Automated tests: 537 passed

The uploader publishes a completion marker after
remote integrity verification.

Repeated execution verifies existing files without
overwriting them. This establishes file-level
idempotency, not exactly-once table ingestion.

Independent Spark source validation remains pending.
