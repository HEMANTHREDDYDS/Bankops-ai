# Final Release Validation

| Metric | Result |
|---|---:|
| Automated tests passed | 866 |
| API requests validated | 14 |
| Banking transactions | 10,000 |
| Quality checks | 64 |
| Failed quality checks | 0 |
| Freshness alerts | 2 |
| Pipeline health | WARNING |
| Authentication | PASS |
| Financial reconciliation | PASS |
| Recovery execution protection | PASS |

## Measured API response times

| Method | Endpoint | Status | Duration (seconds) |
|---|---|---:|---:|
| GET | /health | 200 | 0.004 |
| GET | /api/v1/overview | 401 | 0.0013 |
| GET | /api/v1/overview | 200 | 1.8804 |
| GET | /api/v1/monitoring | 200 | 2.719 |
| GET | /api/v1/incidents | 200 | 1.3619 |
| GET | /api/v1/incidents/e980b7fdfc00dc0a6025e4a306eea8038b028bb95664b3eb7ad811bf8f36c371 | 200 | 1.2405 |
| POST | /api/v1/incidents/e980b7fdfc00dc0a6025e4a306eea8038b028bb95664b3eb7ad811bf8f36c371/investigate | 200 | 1.4783 |
| GET | /api/v1/incidents/e980b7fdfc00dc0a6025e4a306eea8038b028bb95664b3eb7ad811bf8f36c371/recovery-plan | 200 | 1.3148 |
| GET | /api/v1/runbooks/FINANCIAL_RECONCILIATION_FAILURE | 200 | 0.0054 |
| GET | /api/v1/memory/DUPLICATE_TRANSACTION | 200 | 0.0062 |
| GET | /api/v1/rag | 200 | 0.0034 |
| POST | /api/v1/incidents/e980b7fdfc00dc0a6025e4a306eea8038b028bb95664b3eb7ad811bf8f36c371/execute | 404 | 0.0014 |
| GET | /api/v1/incidents?limit=1000 | 422 | 0.0017 |
| GET | /api/v1/incidents/INVALID | 422 | 0.0017 |

Measurements are individual in-process HTTP observations using live SQL queries, not production latency guarantees.
