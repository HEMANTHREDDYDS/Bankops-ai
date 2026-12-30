# Phase 16 - Medallion Architecture

## Architecture

BankOps AI implements three canonical Delta Lake data layers.

    Bronze -> Silver -> Gold
       |         |
       |         +-> Quality validation and quarantine
       +-> Original banking source records

## Verified layer inventory

| Layer | Tables | Records |
|---|---:|---:|
| Bronze | 8 | 23251 |
| Silver | 8 | 23251 |
| Gold | 6 | 2400 |

## Silver capabilities

- Version-pinned Bronze snapshots
- Schema and critical type validation
- Categorical data normalization
- Business rule validation
- Primary key uniqueness
- Six foreign key checks
- Exact duplicate detection
- Controlled quarantine routing
- Financial reconciliation
- Quality-gated publication

## Gold tables

| Table | Records |
|---|---:|
| daily_transaction_kpis | 365 |
| account_balances | 2000 |
| branch_performance | 20 |
| loan_portfolio | 11 |
| settlement_kpis | 3 |
| banking_overview | 1 |

## Verified financial results

| Metric | Value |
|---|---:|
| Transaction success rate | 91.83% |
| Gross attempted value | GBP 4974767.27 |
| Successful transaction value | GBP 4161723.43 |
| Closing account balances | GBP 13281143.64 |
| Outstanding loan principal | GBP 33796661.54 |
| Completed settlements | 4398 |
| Settlement fees | GBP 7497.67 |
| Financial differences | GBP 0.00 |

## Design considerations

The implementation is a quality-gated batch bootstrap of the
canonical Silver and Gold layers.

Identical existing tables can be reused. Differing existing
tables are not automatically overwritten.

Core banking transactions and card payments are measured
separately to avoid double counting.

Customer snapshots and CDC history remain separate. Approved
payments without settlement are not necessarily overdue.

Multi-table publication is not a single atomic transaction.
Continuous ingestion, orchestration and observability remain
subsequent integration work.

## Evidence

- [Silver pipeline results](evidence/phase_16_silver_results.json)
- [Gold pipeline results](evidence/phase_16_gold_results.json)
