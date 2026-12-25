# BankOps AI - Performance and Scalability

## Benchmark methodology

Benchmarks use synthetic banking data,
isolated Python worker processes and
a reproducible generation configuration.

Hardware: macOS ARM64, 32 GiB physical RAM.
Python: 3.11.

All reported profiles exclude file export
and Databricks upload operations.

Development and integration use three runs.
Performance and scale use one run each.

## Measured results

| Profile | Transactions | Total records | Generation (s) | Validation (s) | Total (s) | Peak RAM (MiB) | Quality |
|---|---:|---:|---:|---:|---:|---:|---|
| development | 10,000 | 23,251 | 0.182 | 0.087 | 0.269 | 118.98 | PASS |
| integration | 100,000 | 231,822 | 1.633 | 0.961 | 2.594 | 769.05 | PASS |
| performance | 500,000 | 1,158,267 | 8.673 | 5.142 | 13.815 | 3,644.45 | PASS |
| scale | 1,000,000 | 2,316,305 | 17.387 | 10.584 | 27.971 | 7,271.75 | PASS |

## Scaling analysis

| Transition | Record growth | Generation growth | Validation growth | Memory growth | Generation exponent |
|---|---:|---:|---:|---:|---:|
| development to integration | 9.9704 | 8.9751 | 11.0337 | 6.4637 | 0.9543 |
| integration to performance | 4.9964 | 5.3127 | 5.3507 | 4.7389 | 1.0382 |
| performance to scale | 1.9998 | 2.0046 | 2.0584 | 1.9953 | 1.0035 |

## Verified milestone

- Total records: 2,316,305
- Transactions: 1,000,000
- Total runtime: 27.971s
- Generation throughput: 133,223.65 records/s
- Peak RAM: 7,271.75 MiB
- Quality status: PASS

## Reproduce the benchmarks

```bash
python -m benchmarks.run --profile development --repetitions 3
python -m benchmarks.run --profile integration --repetitions 3
python -m benchmarks.run --profile performance --repetitions 1
python -m benchmarks.run --profile scale --repetitions 1
python -m benchmarks.analyse
python -m benchmarks.publish_report
```

Large profiles require sufficient memory
and must be selected explicitly.

## Limitations

- Results measure local Python processing.
- Distributed Spark performance is not measured.
- File export and cloud transfer are excluded.
- Large profiles have one measured repetition.
- Empirical scaling is not proof of Big-O complexity.
- All banking records are synthetic.
