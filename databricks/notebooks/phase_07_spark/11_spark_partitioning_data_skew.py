# Databricks notebook source
import json
import time

from pathlib import Path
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

transaction_schema = spark.table(
    "bankops.bronze.transactions"
).schema

transactions = (
    spark.read
    .schema(transaction_schema)
    .option("mode", "FAILFAST")
    .json(
        str(
            BATCH_PATH
            / "transactions"
            / "transactions.jsonl"
        )
    )
)

assert transactions.count() == 10000

print("Spark version:", spark.version)
print("Batch ID:", BATCH_ID)
print("Transactions:", transactions.count())

print("[PASS] Environment initialized")

# COMMAND ----------

def analyse_partitions(df, label):

    distribution = (
        df.withColumn(
            "partition_id",
            F.spark_partition_id()
        )
        .groupBy("partition_id")
        .agg(
            F.count("*").alias("record_count")
        )
    )

    rows = distribution.collect()

    counts = [
        row["record_count"]
        for row in rows
    ]

    total_records = sum(counts)

    average_records = (
        total_records / len(counts)
        if counts else 0
    )

    metrics = {
        "experiment": label,
        "observed_partitions": len(counts),
        "total_records": total_records,
        "minimum_records": min(counts) if counts else 0,
        "maximum_records": max(counts) if counts else 0,
        "average_records": round(average_records, 2),
        "skew_ratio": round(
            max(counts) / average_records, 4
        ) if average_records else 0,
    }

    print("=" * 60)

    for key, value in metrics.items():
        print(f"{key}: {value}")

    display(
        spark.createDataFrame(rows)
        .orderBy("partition_id")
    )

    return metrics

# COMMAND ----------

default_metrics = analyse_partitions(
    transactions,
    "DEFAULT_PARTITIONING"
)

assert default_metrics["total_records"] == 10000

print("[PASS] Default partitioning analysed")

# COMMAND ----------

round_robin_df = transactions.repartition(8)

round_robin_metrics = analyse_partitions(
    round_robin_df,
    "ROUND_ROBIN_PARTITIONING"
)

assert round_robin_metrics["total_records"] == 10000

round_robin_df.explain(mode="formatted")

print("[PASS] Round-robin partitioning validated")

# COMMAND ----------

hash_partitioned_df = transactions.repartition(
    8,
    "account_id"
)

hash_metrics = analyse_partitions(
    hash_partitioned_df,
    "HASH_PARTITIONING"
)

assert hash_metrics["total_records"] == 10000

hash_partitioned_df.explain(mode="formatted")

print("[PASS] Hash partitioning validated")

# COMMAND ----------

range_partitioned_df = transactions.repartitionByRange(
    8,
    F.col("amount_pence")
)

range_metrics = analyse_partitions(
    range_partitioned_df,
    "RANGE_PARTITIONING"
)

range_distribution = (
    range_partitioned_df

    .withColumn(
        "partition_id",
        F.spark_partition_id()
    )

    .groupBy("partition_id")

    .agg(
        F.count("*").alias("record_count"),

        F.min("amount_pence").alias(
            "minimum_amount_pence"
        ),

        F.max("amount_pence").alias(
            "maximum_amount_pence"
        )
    )

    .orderBy("partition_id")
)

display(range_distribution)

assert range_metrics["total_records"] == 10000

print("[PASS] Range partitioning validated")

# COMMAND ----------

coalesced_df = hash_partitioned_df.coalesce(2)

coalesce_metrics = analyse_partitions(
    coalesced_df,
    "COALESCE_TO_2"
)

repartitioned_two_df = (
    hash_partitioned_df.repartition(2)
)

repartition_two_metrics = analyse_partitions(
    repartitioned_two_df,
    "REPARTITION_TO_2"
)

assert coalesce_metrics["total_records"] == 10000

assert repartition_two_metrics["total_records"] == 10000

print("\nCOALESCE EXECUTION PLAN")

coalesced_df.explain(mode="formatted")

print("\nREPARTITION EXECUTION PLAN")

repartitioned_two_df.explain(mode="formatted")

print("[PASS] Coalesce and repartition validated")

# COMMAND ----------

skewed_transactions = (
    spark.range(
        0,
        100000,
        numPartitions=8
    )

    .withColumn(
        "transaction_id",
        F.concat(
            F.lit("SKEW_TXN_"),
            F.col("id").cast("string")
        )
    )

    .withColumn(
        "account_id",

        F.when(
            F.col("id") < 80000,
            F.lit("CORPORATE_HOT_ACCOUNT")
        )

        .otherwise(
            F.concat(
                F.lit("RETAIL_ACC_"),

                F.pmod(
                    F.col("id"),
                    F.lit(1000)
                ).cast("string")
            )
        )
    )

    .withColumn(
        "amount_pence",

        (
            F.pmod(
                F.col("id") * 7919,
                F.lit(500000)
            ) + 100
        ).cast("long")
    )

    .select(
        "transaction_id",
        "account_id",
        "amount_pence"
    )
)

hot_account_count = skewed_transactions.filter(
    F.col("account_id") == "CORPORATE_HOT_ACCOUNT"
).count()

assert skewed_transactions.count() == 100000
assert hot_account_count == 80000

print("Total simulated transactions: 100000")
print("Corporate account transactions:", hot_account_count)
print("Corporate account concentration: 80%")

print("[PASS] Controlled data skew generated")

# COMMAND ----------

account_distribution = (
    skewed_transactions

    .groupBy("account_id")

    .agg(
        F.count("*").alias("transaction_count")
    )

    .withColumn(
        "percentage_of_transactions",

        F.round(
            F.col("transaction_count")
            * 100.0 / 100000,
            2
        )
    )

    .orderBy(
        F.col("transaction_count").desc()
    )
)

display(account_distribution.limit(10))

hot_keys = account_distribution.filter(
    F.col("percentage_of_transactions") >= 10
)

hot_key_count = hot_keys.count()

assert hot_key_count == 1

assert hot_keys.first()["transaction_count"] == 80000

print("Detected hot keys:", hot_key_count)

print("[PASS] Skewed business key detected")

# COMMAND ----------

skewed_partitioned_df = (
    skewed_transactions.repartition(
        8,
        "account_id"
    )
)

skew_before_metrics = analyse_partitions(
    skewed_partitioned_df,
    "BEFORE_SALTING"
)

assert skew_before_metrics["total_records"] == 100000

assert skew_before_metrics["maximum_records"] >= 80000

print("[PASS] Partition-level data skew detected")

# COMMAND ----------

SALT_BUCKETS = 32

salted_transactions = (
    skewed_transactions

    .withColumn(
        "salt",

        F.when(
            F.col("account_id")
            == "CORPORATE_HOT_ACCOUNT",

            F.pmod(
                F.xxhash64("transaction_id"),
                F.lit(SALT_BUCKETS)
            )
        )

        .otherwise(F.lit(0))
    )
)

salt_distribution = (
    salted_transactions

    .filter(
        F.col("account_id")
        == "CORPORATE_HOT_ACCOUNT"
    )

    .groupBy("salt")

    .agg(
        F.count("*").alias("record_count")
    )

    .orderBy("salt")
)

display(salt_distribution)

assert salted_transactions.count() == 100000

assert salt_distribution.count() == SALT_BUCKETS

assert salt_distribution.agg(
    F.sum("record_count")
).first()[0] == 80000

print("Salt buckets:", SALT_BUCKETS)

print("[PASS] Deterministic salting implemented")

# COMMAND ----------

salted_partitioned_df = (
    salted_transactions.repartition(
        8,
        "account_id",
        "salt"
    )
)

skew_after_metrics = analyse_partitions(
    salted_partitioned_df,
    "AFTER_SALTING"
)

assert skew_after_metrics["total_records"] == 100000

assert (
    skew_after_metrics["maximum_records"]
    < skew_before_metrics["maximum_records"]
)

print("[PASS] Partition concentration reduced")

# COMMAND ----------

before_maximum = skew_before_metrics[
    "maximum_records"
]

after_maximum = skew_after_metrics[
    "maximum_records"
]

maximum_partition_reduction = round(
    (
        before_maximum - after_maximum
    ) * 100.0 / before_maximum,
    2
)

comparison_results = [
    skew_before_metrics,
    skew_after_metrics
]

display(
    spark.createDataFrame(comparison_results)
)

print("=" * 60)
print("DATA SKEW OPTIMIZATION RESULTS")
print("=" * 60)

print(
    "Maximum partition before:",
    before_maximum
)

print(
    "Maximum partition after:",
    after_maximum
)

print(
    "Skew ratio before:",
    skew_before_metrics["skew_ratio"]
)

print(
    "Skew ratio after:",
    skew_after_metrics["skew_ratio"]
)

print(
    "Maximum partition reduction (%):",
    maximum_partition_reduction
)

assert maximum_partition_reduction > 0

print("[PASS] Data skew optimization validated")

# COMMAND ----------

standard_aggregation = (
    skewed_transactions

    .groupBy("account_id")

    .agg(
        F.count("*").alias("transaction_count"),

        F.sum("amount_pence").alias(
            "total_amount_pence"
        )
    )
)

partial_aggregation = (
    salted_partitioned_df

    .groupBy(
        "account_id",
        "salt"
    )

    .agg(
        F.count("*").alias("partial_count"),

        F.sum("amount_pence").alias(
            "partial_amount_pence"
        )
    )
)

optimized_aggregation = (
    partial_aggregation

    .groupBy("account_id")

    .agg(
        F.sum("partial_count").alias(
            "transaction_count"
        ),

        F.sum("partial_amount_pence").alias(
            "total_amount_pence"
        )
    )
)

display(
    optimized_aggregation.orderBy(
        F.col("transaction_count").desc()
    ).limit(10)
)

print("[PASS] Two-stage salted aggregation completed")

# COMMAND ----------

standard_only_records = (
    standard_aggregation.exceptAll(
        optimized_aggregation
    ).count()
)

optimized_only_records = (
    optimized_aggregation.exceptAll(
        standard_aggregation
    ).count()
)

source_amount = skewed_transactions.agg(
    F.sum("amount_pence")
).first()[0]

optimized_amount = optimized_aggregation.agg(
    F.sum("total_amount_pence")
).first()[0]

optimized_record_count = optimized_aggregation.agg(
    F.sum("transaction_count")
).first()[0]

financial_difference = (
    source_amount - optimized_amount
)

print("Standard-only records:", standard_only_records)

print("Optimized-only records:", optimized_only_records)

print("Optimized transaction count:", optimized_record_count)

print("Source amount:", source_amount)

print("Optimized amount:", optimized_amount)

print("Financial difference:", financial_difference)

assert standard_only_records == 0
assert optimized_only_records == 0

assert optimized_record_count == 100000

assert financial_difference == 0

print("[PASS] Optimized financial reconciliation validated")

# COMMAND ----------

configuration_keys = [
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.shuffle.partitions",
]

for key in configuration_keys:

    try:
        value = spark.conf.get(key)
        print(f"{key}: {value}")

    except Exception as error:
        print(
            f"{key}: unavailable "
            f"({type(error).__name__})"
        )

print("\nSTANDARD AGGREGATION PLAN")

standard_aggregation.explain(
    mode="formatted"
)

print("\nSALTED AGGREGATION PLAN")

optimized_aggregation.explain(
    mode="formatted"
)

print("[PASS] Execution plan inspection completed")

# COMMAND ----------

from statistics import median


def execute_aggregation(df):

    return df.agg(
        F.sum("transaction_count").alias(
            "record_count"
        ),

        F.sum("total_amount_pence").alias(
            "financial_total"
        )
    ).first()


# Warm-up executions
execute_aggregation(standard_aggregation)
execute_aggregation(optimized_aggregation)

standard_times = []
optimized_times = []

for run in range(3):

    experiments = [
        (
            standard_aggregation,
            standard_times
        ),
        (
            optimized_aggregation,
            optimized_times
        )
    ]

    # Alternate execution order
    if run % 2 == 1:
        experiments.reverse()

    for df, timings in experiments:

        start = time.perf_counter()

        result = execute_aggregation(df)

        elapsed = time.perf_counter() - start

        assert result["record_count"] == 100000

        assert result["financial_total"] == source_amount

        timings.append(elapsed)

standard_median = median(standard_times)

optimized_median = median(optimized_times)

speedup_ratio = (
    standard_median / optimized_median
)

print("Standard execution times:", standard_times)

print("Salted execution times:", optimized_times)

print(
    "Standard median (seconds):",
    round(standard_median, 4)
)

print(
    "Salted median (seconds):",
    round(optimized_median, 4)
)

print(
    "Measured speedup ratio:",
    round(speedup_ratio, 4)
)

print("[PASS] Performance experiment completed")

# COMMAND ----------

assert default_metrics["total_records"] == 10000

assert round_robin_metrics["total_records"] == 10000

assert hash_metrics["total_records"] == 10000

assert range_metrics["total_records"] == 10000

assert coalesce_metrics["total_records"] == 10000

assert repartition_two_metrics["total_records"] == 10000

assert hot_key_count == 1

assert hot_account_count == 80000

assert maximum_partition_reduction > 0

assert standard_only_records == 0

assert optimized_only_records == 0

assert financial_difference == 0

assert optimized_record_count == 100000

print("=" * 65)
print("BANKOPS AI - PARTITIONING AND DATA SKEW")
print("=" * 65)

print("Original banking transactions: 10000")

print("Simulated skew transactions: 100000")

print("Detected hot keys:", hot_key_count)

print("Hot account records:", hot_account_count)

print("Maximum partition before:", before_maximum)

print("Maximum partition after:", after_maximum)

print(
    "Maximum partition reduction (%):",
    maximum_partition_reduction
)

print(
    "Skew ratio before:",
    skew_before_metrics["skew_ratio"]
)

print(
    "Skew ratio after:",
    skew_after_metrics["skew_ratio"]
)

print(
    "Standard median runtime:",
    round(standard_median, 4)
)

print(
    "Salted median runtime:",
    round(optimized_median, 4)
)

print(
    "Measured speedup ratio:",
    round(speedup_ratio, 4)
)

print("Financial difference:", financial_difference)

print("\nDefault partitioning: PASS")
print("Round-robin partitioning: PASS")
print("Hash partitioning: PASS")
print("Range partitioning: PASS")
print("Coalesce and repartition: PASS")
print("Data skew detection: PASS")
print("Deterministic salting: PASS")
print("Partition concentration reduction: PASS")
print("Two-stage aggregation: PASS")
print("Financial reconciliation: PASS")
print("Performance experiment: PASS")

print("\n[PASS] Phase 7.9 completed")

# COMMAND ----------

