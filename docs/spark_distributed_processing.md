# BankOps AI - Distributed Spark Processing

## Overview

Phase 7 implements distributed banking analytics, financial
reconciliation, data quality validation and query optimization
using PySpark and Databricks Free Edition.

All banking records are synthetic.

## Technical Capabilities

- Spark DataFrame transformations and actions
- Explicit banking schemas
- Narrow and wide transformations
- Spark SQL and temporary views
- Distributed joins and referential integrity
- Window functions and historical feature engineering
- Hash, range and round-robin partitioning
- Data skew detection and deterministic salting
- Shuffle optimization and broadcast joins
- Catalyst logical and physical plan inspection
- Distributed financial reconciliation
- Distributed data quality checks
- Controlled data corruption experiments
- Million-transaction scalability benchmarking

## Verified Banking Dataset

| Metric | Result |
|---|---:|
| Banking entities | 8 |
| Source records | 23,251 |
| Transactions | 10,000 |
| Accounts | 2,000 |
| Successful transactions | 9,183 |
| Closing account balances | GBP 13,281,143.64 |
| Account financial discrepancy | GBP 0.00 |
| Settlement records | 4,526 |
| Completed settlements | 4,398 |
| Net completed settlements | GBP 492,342.16 |
| Settlement financial discrepancy | GBP 0.00 |
| Operational settlement issues | 213 |

## Data Quality and Reliability

The distributed quality framework passed 115 implemented checks.

Eight controlled data quality corruption scenarios were detected
and received blocking decisions.

Six additional financial reconciliation incident scenarios
were detected during settlement validation.

These are controlled test results, not general production
incident detection rates.

## Data Skew Optimization

A separate 100,000-record experiment concentrated 80% of
transactions under a single corporate account.

| Metric | Before | After salting |
|---|---:|---:|
| Maximum partition records | 82,340 | 19,483 |
| Skew ratio | 6.5872 | 1.5586 |
| Median runtime (seconds) | 0.2614 | 0.3560 |

Maximum partition concentration decreased by 76.34%.

Salting improved record distribution but increased measured
runtime for this workload.

## Shuffle Optimization

A 500,000-record synthetic workload compared standard joins,
broadcast joins and pre-aggregation.

Pre-aggregation reduced join input from 450,000 to 1,800
records, a reduction of 99.6%.

| Strategy | Median runtime |
|---|---:|
| Standard | 0.3581 seconds |
| Broadcast | 0.3547 seconds |
| Pre-aggregation | 0.3565 seconds |

All strategies produced identical financial results.

## Catalyst Query Optimization

| Strategy | Median runtime |
|---|---:|
| Standard DataFrame | 0.5513 seconds |
| Optimized DataFrame | 0.5380 seconds |
| Spark SQL | 0.6367 seconds |

All query strategies returned equivalent results.

## Distributed Scalability Benchmark

| Transactions | Validation (s) | Processing (s) | Source records/s |
|---:|---:|---:|---:|
| 10,000 | 0.2973 | 0.3220 | 31,056.68 |
| 100,000 | 0.3086 | 0.3411 | 293,134.11 |
| 500,000 | 0.4032 | 0.3299 | 1,515,388.98 |
| 1,000,000 | 0.3676 | 0.3323 | 3,009,333.57 |

The largest workload contained one million synthetic
transactions, including 900,000 successful transactions.

Financial discrepancies and invalid records were zero.

Benchmark evidence:
[evidence/spark_scalability_results.json](evidence/spark_scalability_results.json)

## Limitations

- Synthetic range-generated workloads, not live banking feeds.
- Warm query benchmarks, not full end-to-end ETL timings.
- No persistent storage ingestion or Delta write benchmarking.
- No independent executor memory or network measurements.
- Quality scores represent implemented rules passing.
- Quality gates are decision simulations, not production enforcement.
- Registered schemas are reused rather than independently
  compared against every YAML contract constraint.
- Financial reconciliation uses a simplified banking model,
  not a complete double-entry ledger.

## Next Phase

Phase 8 introduces metadata-driven data ingestion, reusable
pipeline configurations, ingestion audit records and controlled
source-to-Bronze processing.
