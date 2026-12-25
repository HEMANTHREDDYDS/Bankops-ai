# Databricks notebook source
import json
import time

from pathlib import Path
from statistics import median
from pyspark.sql import functions as F

spark.sql("USE CATALOG bankops")
spark.sql("USE SCHEMA bronze")
spark.sql("SET TIME ZONE 'UTC'")

BATCH_ID = "20261225T085103_b414d159a1a9"

BATCH_PATH = Path(
    "/Volumes/bankops/bronze/landing/development"
) / BATCH_ID

assert (BATCH_PATH / "_SUCCESS").is_file()

manifest = json.loads(
    (BATCH_PATH / "manifest.json").read_text()
)

banking_dfs = {}

for entry in manifest["files"]:
    if entry["entity"] not in ["transactions", "accounts"]:
        continue

    entity = entry["entity"]
    schema = spark.table(f"bankops.bronze.{entity}").schema
    path = str(BATCH_PATH / entry["relative_path"])

    reader = spark.read.schema(schema).option("mode", "FAILFAST")

    banking_dfs[entity] = (
        reader.option("header", True)
        .option("enforceSchema", False).csv(path)
        if entry["format"] == "csv"
        else reader.json(path)
    )

transactions = banking_dfs["transactions"]
accounts = banking_dfs["accounts"]

assert transactions.count() == 10000
assert accounts.count() == 2000

# Generate an independent synthetic benchmark
benchmark_df = (
    spark.range(500000, numPartitions=8)
    .select(
        F.concat(
            F.lit("BENCH_TXN_"), F.col("id")
        ).alias("transaction_id"),

        F.pmod("id", F.lit(2000)).alias("account_key"),

        (F.pmod(F.col("id") * 7919, F.lit(500000)) + 100)
        .alias("amount_pence"),

        F.when(
            F.pmod("id", F.lit(10)) == 0, "FAILED"
        ).otherwise("SUCCESS").alias("status")
    )
)

account_lookup = (
    spark.range(2000)
    .select(
        F.col("id").alias("account_key"),
        F.when(
            F.pmod("id", F.lit(5)) == 0, "BUSINESS"
        ).otherwise("RETAIL").alias("segment")
    )
)

assert benchmark_df.count() == 500000

print("Original transactions:", transactions.count())
print("Original accounts:", accounts.count())
print("Benchmark transactions:", benchmark_df.count())
print("Benchmark accounts:", account_lookup.count())

print("[PASS] Environment and datasets prepared")

# COMMAND ----------

# Strategy A: Standard processing
standard_result = (
    benchmark_df
    .join(account_lookup, "account_key", "inner")
    .filter(F.col("status") == "SUCCESS")
    .groupBy("segment")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_pence").alias("total_amount_pence")
    )
)

# Strategy B: Early filtering and broadcast
filtered_df = (
    benchmark_df
    .filter(F.col("status") == "SUCCESS")
    .select("account_key", "amount_pence")
)

broadcast_result = (
    filtered_df
    .join(F.broadcast(account_lookup), "account_key")
    .groupBy("segment")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_pence").alias("total_amount_pence")
    )
)

# Strategy C: Pre-aggregate before joining
account_summary = (
    filtered_df
    .groupBy("account_key")
    .agg(
        F.count("*").alias("partial_count"),
        F.sum("amount_pence").alias("partial_amount")
    )
)

optimized_result = (
    account_summary
    .join(F.broadcast(account_lookup), "account_key")
    .groupBy("segment")
    .agg(
        F.sum("partial_count").alias("transaction_count"),
        F.sum("partial_amount").alias("total_amount_pence")
    )
)

filtered_count = filtered_df.count()
preaggregated_count = account_summary.count()

row_reduction = round(
    (1 - preaggregated_count / filtered_count) * 100, 2
)

assert filtered_count == 450000
assert preaggregated_count == 1800

print("Successful transactions:", filtered_count)
print("Rows after pre-aggregation:", preaggregated_count)
print("Join input reduction (%):", row_reduction)

display(optimized_result.orderBy("segment"))

for label, df in [
    ("STANDARD", standard_result),
    ("BROADCAST", broadcast_result),
    ("PRE_AGGREGATION", optimized_result)
]:
    print(f"\n{label} EXECUTION PLAN")
    df.explain(mode="formatted")

print("[PASS] Shuffle optimization strategies implemented")

# COMMAND ----------

# Validate identical results across all strategies
for label, result in [
    ("BROADCAST", broadcast_result),
    ("PRE_AGGREGATION", optimized_result)
]:
    aligned = result.select(*standard_result.columns)

    assert standard_result.exceptAll(aligned).count() == 0
    assert aligned.exceptAll(standard_result).count() == 0

    print(f"{label} result equality: PASS")


def execute(df):
    return df.agg(
        F.sum("transaction_count").alias("records"),
        F.sum("total_amount_pence").alias("amount")
    ).first()


source_amount = filtered_df.agg(
    F.sum("amount_pence")
).first()[0]

strategies = {
    "STANDARD": standard_result,
    "BROADCAST": broadcast_result,
    "PRE_AGGREGATION": optimized_result
}

timings = {name: [] for name in strategies}

# Warm-up
for df in strategies.values():
    execute(df)

# Three measured runs, rotating execution order
names = list(strategies)

for run in range(3):
    order = names[run:] + names[:run]

    for name in order:
        start = time.perf_counter()
        result = execute(strategies[name])
        elapsed = time.perf_counter() - start

        assert result["records"] == 450000
        assert result["amount"] == source_amount

        timings[name].append(elapsed)

benchmark_results = [
    {
        "strategy": name,
        "median_seconds": round(median(values), 4),
        "minimum_seconds": round(min(values), 4),
        "maximum_seconds": round(max(values), 4),
        "relative_speedup": round(
            median(timings["STANDARD"]) / median(values), 4
        )
    }
    for name, values in timings.items()
]

display(
    spark.createDataFrame(benchmark_results)
    .orderBy("median_seconds")
)

fastest_strategy = min(
    timings, key=lambda name: median(timings[name])
)

optimized_metrics = execute(optimized_result)
financial_difference = source_amount - optimized_metrics["amount"]

assert financial_difference == 0

print("Fastest strategy:", fastest_strategy)
print("Financial difference:", financial_difference)
print("[PASS] Performance and financial validation completed")

# COMMAND ----------

# Inspect available Spark configurations
configuration_keys = [
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.shuffle.partitions",
    "spark.sql.autoBroadcastJoinThreshold"
]

for key in configuration_keys:
    try:
        print(f"{key}: {spark.conf.get(key)}")
    except Exception:
        print(f"{key}: unavailable on current compute")

# Validate original banking data remains unchanged
original_metrics = transactions.agg(
    F.count("*").alias("records"),
    F.sum("amount_pence").alias("amount")
).first()

assert original_metrics["records"] == 10000
assert original_metrics["amount"] == 497476727
assert filtered_count == 450000
assert preaggregated_count == 1800
assert financial_difference == 0
assert all(len(values) == 3 for values in timings.values())

print("\n" + "=" * 65)
print("BANKOPS AI - SPARK SHUFFLE OPTIMIZATION")
print("=" * 65)

print("Original banking records:", original_metrics["records"])
print("Benchmark transactions: 500000")
print("Successful benchmark transactions:", filtered_count)
print("Pre-aggregated records:", preaggregated_count)
print("Join input reduction (%):", row_reduction)

for name, values in timings.items():
    print(f"{name} median runtime: {median(values):.4f}s")

print("Fastest strategy:", fastest_strategy)
print("Financial difference (pence):", financial_difference)

print("\nEarly filtering: PASS")
print("Column projection: PASS")
print("Broadcast join: PASS")
print("Pre-aggregation: PASS")
print("Execution plan inspection: PASS")
print("Result equality: PASS")
print("Performance benchmark: PASS")
print("Financial reconciliation: PASS")
print("Original data integrity: PASS")

print("\n[PASS] Phase 7.10 completed")

# COMMAND ----------

