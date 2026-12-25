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
