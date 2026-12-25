# Databricks notebook source
import time
import json

from statistics import median
from pyspark.sql import functions as F

spark.sql("USE CATALOG bankops")
spark.sql("USE SCHEMA bronze")
spark.sql("SET TIME ZONE 'UTC'")

WORKLOADS = {
    "development": 10000,
    "integration": 100000,
    "performance": 500000,
    "scale": 1000000
}

PARTITIONS = 8
REPETITIONS = 3
ACCOUNT_COUNT = 2000

account_lookup = (
    spark.range(ACCOUNT_COUNT)
    .select(
        F.col("id").alias("account_key"),
        F.when(
            F.pmod("id", F.lit(5)) == 0, "BUSINESS"
        ).otherwise("RETAIL").alias("segment")
    )
)


def generate_transactions(size, partitions=8):

    return (
        spark.range(size, numPartitions=partitions)
        .select(
            F.concat(
                F.lit("BENCH_TXN_"), F.col("id")
            ).alias("transaction_id"),

            F.pmod(
                "id", F.lit(ACCOUNT_COUNT)
            ).alias("account_key"),

            (
                F.pmod(
                    F.col("id") * 7919,
                    F.lit(500000)
                ) + 100
            ).cast("long").alias("amount_pence"),

            F.when(
                F.pmod("id", F.lit(10)) == 0,
                "FAILED"
            ).otherwise("SUCCESS").alias("status"),

            F.lit("GBP").alias("currency"),

            F.when(
                F.pmod("id", F.lit(2)) == 0,
                "CREDIT"
            ).otherwise("DEBIT").alias("direction")
        )
    )


assert account_lookup.count() == ACCOUNT_COUNT

sample_df = generate_transactions(10000)

assert sample_df.count() == 10000

display(sample_df.limit(10))

print("Spark version:", spark.version)
print("Benchmark workloads:", WORKLOADS)
print("Requested source partitions:", PARTITIONS)
print("Repetitions:", REPETITIONS)
print("[PASS] Benchmark environment initialized")

# COMMAND ----------

def build_pipeline(df):

    valid_transactions = (
        df.filter(F.col("status") == "SUCCESS")
        .select(
            "account_key",
            "amount_pence",
            "direction"
        )
    )

    enriched = valid_transactions.join(
        F.broadcast(account_lookup),
        "account_key",
        "inner"
    )

    return (
        enriched.groupBy("account_key", "segment")
        .agg(
            F.count("*").alias("transaction_count"),

            F.sum("amount_pence").alias(
                "gross_amount_pence"
            ),

            F.sum(
                F.when(
                    F.col("direction") == "CREDIT",
                    F.col("amount_pence")
                ).otherwise(0)
            ).alias("credit_pence"),

            F.sum(
                F.when(
                    F.col("direction") == "DEBIT",
                    F.col("amount_pence")
                ).otherwise(0)
            ).alias("debit_pence")
        )
        .withColumn(
            "net_movement_pence",
            F.col("credit_pence") - F.col("debit_pence")
        )
    )


def validate_source(df, expected_size):

    metrics = df.agg(
        F.count("*").alias("records"),

        F.countDistinct("transaction_id").alias(
            "unique_transactions"
        ),

        F.sum(
            F.when(
                F.col("status") == "SUCCESS", 1
            ).otherwise(0)
        ).alias("successful"),

        F.sum(
            F.when(
                F.col("status") == "SUCCESS",
                F.col("amount_pence")
            ).otherwise(0)
        ).alias("successful_amount"),

        F.sum(
            F.when(
                F.col("amount_pence").isNull()
                | (F.col("amount_pence") <= 0)
                | F.col("currency").isNull()
                | (F.col("currency") != "GBP")
                | F.col("account_key").isNull()
                | F.col("status").isNull()
                | ~F.col("status").isin("SUCCESS", "FAILED")
                | F.col("direction").isNull()
                | ~F.col("direction").isin("CREDIT", "DEBIT"),
                1
            ).otherwise(0)
        ).alias("invalid_records")
    ).first().asDict()

    assert metrics["records"] == expected_size
    assert metrics["unique_transactions"] == expected_size
    assert metrics["successful"] == expected_size * 9 // 10
    assert metrics["invalid_records"] == 0

    return metrics


def execute_pipeline(pipeline, source_metrics):

    rows = pipeline.collect()

    records = sum(r["transaction_count"] for r in rows)
    gross = sum(r["gross_amount_pence"] for r in rows)
    credits = sum(r["credit_pence"] for r in rows)
    debits = sum(r["debit_pence"] for r in rows)
    net = sum(r["net_movement_pence"] for r in rows)

    assert records == source_metrics["successful"]
    assert gross == source_metrics["successful_amount"]
    assert gross == credits + debits
    assert net == credits - debits

    return {
        "processed_transactions": records,
        "aggregated_accounts": len(rows),
        "gross_amount_pence": gross,
        "financial_difference_pence":
            source_metrics["successful_amount"] - gross
    }


sample_metrics = validate_source(sample_df, 10000)
sample_pipeline = build_pipeline(sample_df)

sample_result = execute_pipeline(
    sample_pipeline, sample_metrics
)

display(sample_pipeline.limit(10))

print(sample_result)

sample_pipeline.explain(mode="formatted")

print("[PASS] Distributed processing engine validated")

# COMMAND ----------

benchmark_results = []

for profile, size in WORKLOADS.items():

    print("\n" + "=" * 60)
    print(f"BENCHMARK: {profile.upper()}")
    print(f"Source transactions: {size:,}")

    df = generate_transactions(size, PARTITIONS)

    # Measure source quality validation separately
    start = time.perf_counter()
    source_metrics = validate_source(df, size)
    validation_seconds = time.perf_counter() - start

    pipeline = build_pipeline(df)

    # Warm-up
    execute_pipeline(pipeline, source_metrics)

    runtimes = []

    for run in range(REPETITIONS):

        start = time.perf_counter()

        result = execute_pipeline(
            pipeline, source_metrics
        )

        elapsed = time.perf_counter() - start

        runtimes.append(elapsed)

        print(f"Run {run + 1}: {elapsed:.4f}s")

    median_runtime = median(runtimes)

    benchmark_results.append({
        "profile": profile,
        "source_transactions": size,
        "processed_transactions":
            result["processed_transactions"],
        "aggregated_accounts":
            result["aggregated_accounts"],
        "requested_partitions": PARTITIONS,
        "repetitions": REPETITIONS,
        "validation_seconds": round(validation_seconds, 4),
        "median_runtime_seconds": round(median_runtime, 4),
        "minimum_runtime_seconds": round(min(runtimes), 4),
        "maximum_runtime_seconds": round(max(runtimes), 4),
        "source_throughput_per_second": round(
            size / median_runtime, 2
        ),
        "successful_throughput_per_second": round(
            result["processed_transactions"] / median_runtime, 2
        ),
        "gross_amount_pence":
            result["gross_amount_pence"],
        "financial_difference_pence":
            result["financial_difference_pence"],
        "invalid_records": source_metrics["invalid_records"],
        "quality_status": "PASS"
    })

    print(f"Median runtime: {median_runtime:.4f}s")
    print(f"Source throughput: {size / median_runtime:,.2f}/s")
    print("Financial difference:", result["financial_difference_pence"])
    print(f"[PASS] {profile.upper()} benchmark completed")

benchmark_df = spark.createDataFrame(benchmark_results)

display(
    benchmark_df.orderBy("source_transactions")
)

assert len(benchmark_results) == 4

print("\n[PASS] All scalability benchmarks completed")

# COMMAND ----------

scale_results = []

for previous, current in zip(
    benchmark_results[:-1],
    benchmark_results[1:]
):

    volume_growth = (
        current["source_transactions"]
        / previous["source_transactions"]
    )

    runtime_growth = (
        current["median_runtime_seconds"]
        / previous["median_runtime_seconds"]
    )

    scale_results.append({
        "comparison":
            f"{previous['profile']} -> {current['profile']}",

        "volume_growth": round(volume_growth, 4),

        "runtime_growth": round(runtime_growth, 4),

        "throughput_change_percent": round(
            (
                current["source_throughput_per_second"]
                / previous["source_throughput_per_second"]
                - 1
            ) * 100, 2
        )
    })

display(spark.createDataFrame(scale_results))

million_result = next(
    r for r in benchmark_results
    if r["profile"] == "scale"
)

assert million_result["source_transactions"] == 1000000
assert million_result["processed_transactions"] == 900000

assert all(
    r["financial_difference_pence"] == 0
    for r in benchmark_results
)

assert all(
    r["quality_status"] == "PASS"
    and r["invalid_records"] == 0
    for r in benchmark_results
)

assert sum(
    r["source_transactions"] for r in benchmark_results
) == 1610000

assert sum(
    r["processed_transactions"] for r in benchmark_results
) == 1449000

assert all(
    r["aggregated_accounts"] == 1800
    for r in benchmark_results
)

print("=" * 65)
print("BANKOPS AI - DISTRIBUTED SCALABILITY BENCHMARK")
print("=" * 65)

for r in benchmark_results:

    print(f"\n{r['profile'].upper()}")
    print("Source transactions:", r["source_transactions"])
    print("Successful transactions:", r["processed_transactions"])
    print("Validation runtime:", r["validation_seconds"])
    print("Median processing runtime:", r["median_runtime_seconds"])
    print("Throughput (source records/s):",
          r["source_throughput_per_second"])
    print("Financial difference:", r["financial_difference_pence"])

print("\n" + "=" * 65)
print("MILLION-TRANSACTION MILESTONE")
print("=" * 65)

print("Source transactions:", million_result["source_transactions"])
print("Successful transactions:", million_result["processed_transactions"])
print("Aggregated accounts:", million_result["aggregated_accounts"])
print("Median runtime:", million_result["median_runtime_seconds"])
print("Throughput:", million_result["source_throughput_per_second"])
print("Invalid records:", million_result["invalid_records"])
print("Financial difference:", million_result["financial_difference_pence"])

print("\nDistributed data generation: PASS")
print("Million-transaction processing: PASS")
print("Distributed quality validation: PASS")
print("Broadcast enrichment: PASS")
print("Financial aggregation: PASS")
print("Financial reconciliation: PASS")
print("Repeated performance measurement: PASS")
print("Scalability analysis: PASS")

print("\n[PASS] Phase 7.14 completed")

# JSON evidence for Phase 7.15 documentation
print("\nBENCHMARK EVIDENCE JSON")

print(json.dumps({
    "spark_version": spark.version,
    "benchmark_results": benchmark_results,
    "scalability_analysis": scale_results
}, indent=2))

# COMMAND ----------

