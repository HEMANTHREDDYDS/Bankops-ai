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
print("Transaction records:", transactions.count())

print("[PASS] Environment initialized")

# COMMAND ----------

narrow_df = (
    transactions
    .filter(F.col("status") == "SUCCESS")
    .select(
        "transaction_id",
        "account_id",
        "amount_pence",
        "transaction_type"
    )
    .withColumn(
        "amount_gbp",
        (
            F.col("amount_pence")
            .cast("decimal(24,2)") / 100
        ).cast("decimal(24,2)")
    )
)

display(narrow_df.limit(10))

assert narrow_df.count() == 9183

print("Successful records:", narrow_df.count())

print("[PASS] Narrow transformations completed")

# COMMAND ----------

narrow_df.explain(mode="formatted")

# COMMAND ----------

wide_df = (
    narrow_df
    .groupBy("account_id")
    .agg(
        F.count("*").alias("transaction_count"),

        F.sum("amount_pence").alias(
            "total_amount_pence"
        ),

        F.max("amount_pence").alias(
            "maximum_amount_pence"
        )
    )
)

display(wide_df.limit(20))

print("Aggregated accounts:", wide_df.count())

print("[PASS] Wide transformation completed")

# COMMAND ----------

wide_df.explain(mode="formatted")

# COMMAND ----------

source_totals = narrow_df.agg(
    F.count("*").alias("record_count"),
    F.sum("amount_pence").alias("total_pence")
).first()

aggregated_totals = wide_df.agg(
    F.sum("transaction_count").alias("record_count"),
    F.sum("total_amount_pence").alias("total_pence")
).first()

record_difference = (
    source_totals["record_count"]
    - aggregated_totals["record_count"]
)

financial_difference = (
    source_totals["total_pence"]
    - aggregated_totals["total_pence"]
)

print("Source records:", source_totals["record_count"])

print(
    "Aggregated records:",
    aggregated_totals["record_count"]
)

print("Source amount:", source_totals["total_pence"])

print(
    "Aggregated amount:",
    aggregated_totals["total_pence"]
)

print("Record difference:", record_difference)

print("Financial difference (pence):", financial_difference)

assert record_difference == 0
assert financial_difference == 0

print("[PASS] Financial reconciliation validated")

# COMMAND ----------

partition_distribution = (
    transactions
    .withColumn(
        "partition_id",
        F.spark_partition_id()
    )
    .groupBy("partition_id")
    .agg(
        F.count("*").alias("record_count")
    )
    .orderBy("partition_id")
)

display(partition_distribution)

partition_count = partition_distribution.count()

print("Observed partitions:", partition_count)

assert (
    partition_distribution
    .agg(F.sum("record_count"))
    .first()[0]
) == 10000

print("[PASS] Partition distribution validated")

# COMMAND ----------

repartitioned_transactions = transactions.repartition(
    8,
    "account_id"
)

repartition_distribution = (
    repartitioned_transactions
    .withColumn(
        "partition_id",
        F.spark_partition_id()
    )
    .groupBy("partition_id")
    .agg(
        F.count("*").alias("record_count")
    )
    .orderBy("partition_id")
)

display(repartition_distribution)

assert (
    repartition_distribution
    .agg(F.sum("record_count"))
    .first()[0]
) == 10000

print(
    "Observed non-empty partitions:",
    repartition_distribution.count()
)

print("[PASS] Repartitioning validated")

# COMMAND ----------

print("=" * 60)
print("NARROW TRANSFORMATION PLAN")
print("=" * 60)

narrow_df.explain(mode="formatted")

print("=" * 60)
print("WIDE TRANSFORMATION PLAN")
print("=" * 60)

wide_df.explain(mode="formatted")

print("=" * 60)
print("REPARTITION EXECUTION PLAN")
print("=" * 60)

repartitioned_transactions.explain(
    mode="formatted"
)

# COMMAND ----------

original_records = transactions.count()

repartitioned_records = (
    repartitioned_transactions.count()
)

assert original_records == 10000
assert repartitioned_records == original_records

assert record_difference == 0
assert financial_difference == 0

assert narrow_df.count() == 9183

print("=" * 65)
print("BANKOPS AI - NARROW AND WIDE TRANSFORMATIONS")
print("=" * 65)

print("Original records:", original_records)
print("Successful records:", narrow_df.count())
print("Repartitioned records:", repartitioned_records)
print("Record difference:", record_difference)
print("Financial difference:", financial_difference)

print("\nNarrow transformations: PASS")
print("Wide transformations: PASS")
print("Partition distribution: PASS")
print("Repartitioning: PASS")
print("Financial reconciliation: PASS")

print("\n[PASS] Phase 7.5 completed")

# COMMAND ----------

