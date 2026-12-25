# Databricks notebook source
import json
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

print("Spark version:", spark.version)
print("Batch ID:", BATCH_ID)
print("Source records:", manifest["total_records"])

print("[PASS] Environment initialized")

# COMMAND ----------

banking_dfs = {}

for entry in manifest["files"]:

    entity = entry["entity"]

    schema = spark.table(
        f"bankops.bronze.{entity}"
    ).schema

    path = str(
        BATCH_PATH / entry["relative_path"]
    )

    reader = (
        spark.read
        .schema(schema)
        .option("mode", "FAILFAST")
    )

    if entry["format"] == "csv":

        df = (
            reader
            .option("header", True)
            .option("enforceSchema", False)
            .csv(path)
        )

    elif entry["format"] == "jsonl":

        df = reader.json(path)

    else:
        raise ValueError("Unsupported file format")

    banking_dfs[entity] = df

    print(f"[PASS] Loaded {entity}")

assert len(banking_dfs) == 8

transactions = banking_dfs["transactions"]
customers = banking_dfs["customers"]
accounts = banking_dfs["accounts"]
payments = banking_dfs["card_payments"]
loans = banking_dfs["loans"]
settlements = banking_dfs["settlements"]

print("[PASS] Banking DataFrames initialized")

# COMMAND ----------

transaction_projection = transactions.select(
    "transaction_id",
    "account_id",
    "transaction_type",
    "amount_pence",
    "status",
)

display(transaction_projection.limit(10))

print("Original columns:", len(transactions.columns))

print(
    "Selected columns:",
    len(transaction_projection.columns)
)

assert len(transaction_projection.columns) == 5

print("[PASS] Column projection completed")

# COMMAND ----------

successful_transactions = transactions.filter(
    F.col("status") == "SUCCESS"
)

failed_transactions = transactions.where(
    F.col("status") == "FAILED"
)

pending_transactions = transactions.filter(
    F.col("status") == "PENDING"
)

success_count = successful_transactions.count()
failed_count = failed_transactions.count()
pending_count = pending_transactions.count()

print("Successful:", success_count)
print("Failed:", failed_count)
print("Pending:", pending_count)

assert (
    success_count + failed_count + pending_count
) == transactions.count()

print("[PASS] Transaction filtering validated")

# COMMAND ----------

transactions_enriched = (
    transactions
    .withColumn(
        "amount_gbp",
        (
            F.col("amount_pence")
            .cast("decimal(24,2)") / 100
        ).cast("decimal(24,2)")
    )
    .withColumn(
        "ingestion_latency_seconds",
        F.col("ingestion_timestamp").cast("long")
        - F.col("transaction_timestamp").cast("long")
    )
)

display(
    transactions_enriched.select(
        "transaction_id",
        "amount_pence",
        "amount_gbp",
        "ingestion_latency_seconds"
    ).limit(10)
)

assert len(transactions_enriched.columns) == 12

print("[PASS] Financial columns created")

# COMMAND ----------

transactions_enriched = (
    transactions_enriched
    .withColumn(
        "amount_band",
        F.when(
            F.col("amount_pence") < 10000,
            "LOW"
        )
        .when(
            F.col("amount_pence") < 100000,
            "MEDIUM"
        )
        .when(
            F.col("amount_pence") < 1000000,
            "HIGH"
        )
        .otherwise("VERY_HIGH")
    )
)

display(
    transactions_enriched.select(
        "transaction_id",
        "amount_gbp",
        "amount_band",
        "status"
    ).limit(20)
)

print("[PASS] Transaction amount classification completed")

# COMMAND ----------

high_value_transactions = (
    transactions_enriched
    .filter(
        (F.col("status") == "SUCCESS")
        &
        (F.col("amount_pence") >= 100000)
    )
    .orderBy(F.col("amount_pence").desc())
)

display(
    high_value_transactions.select(
        "transaction_id",
        "account_id",
        "transaction_type",
        "amount_gbp",
        "amount_band"
    ).limit(20)
)

print(
    "Successful high-value transactions:",
    high_value_transactions.count()
)

print("[PASS] Multiple-condition filtering completed")

# COMMAND ----------

print("Transaction types:")

display(
    transactions.select("transaction_type")
    .distinct()
    .orderBy("transaction_type")
)

print("Transaction channels:")

display(
    transactions.select("channel")
    .distinct()
    .orderBy("channel")
)

print("Unique transacting accounts:")

unique_accounts = (
    transactions.select("account_id")
    .distinct()
    .count()
)

print(unique_accounts)

print("[PASS] Distinct value analysis completed")

# COMMAND ----------

duplicate_sample = transactions.limit(1)

corrupted_transactions = transactions.unionByName(
    duplicate_sample
)

original_count = transactions.count()
corrupted_count = corrupted_transactions.count()

duplicate_ids = (
    corrupted_transactions
    .groupBy("transaction_id")
    .count()
    .filter(F.col("count") > 1)
)

display(duplicate_ids)

recovered_transactions = (
    corrupted_transactions.dropDuplicates()
)

recovered_count = recovered_transactions.count()

print("Original records:", original_count)
print("Corrupted records:", corrupted_count)
print("Duplicate transaction IDs:", duplicate_ids.count())
print("Recovered records:", recovered_count)

assert corrupted_count == original_count + 1
assert duplicate_ids.count() == 1
assert recovered_count == original_count

print("[PASS] Duplicate detection and recovery validated")

# COMMAND ----------

amount_band_summary = (
    transactions_enriched
    .groupBy("amount_band")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_pence").alias("total_pence"),
        F.round(
            F.avg("amount_gbp"), 2
        ).alias("average_amount_gbp"),
        F.max("amount_gbp").alias("max_amount_gbp"),
        F.min("amount_gbp").alias("min_amount_gbp"),
    )
    .withColumn(
        "total_amount_gbp",
        (
            F.col("total_pence")
            .cast("decimal(24,2)") / 100
        ).cast("decimal(24,2)")
    )
    .orderBy(F.col("total_pence").desc())
)

display(amount_band_summary)

print("[PASS] Transaction amount aggregation completed")

# COMMAND ----------

banking_kpis = transactions_enriched.agg(

    F.count("*").alias("total_transactions"),

    F.sum(
        F.when(F.col("status") == "SUCCESS", 1)
        .otherwise(0)
    ).alias("successful_transactions"),

    F.sum(
        F.when(F.col("status") == "FAILED", 1)
        .otherwise(0)
    ).alias("failed_transactions"),

    F.sum(
        F.when(F.col("status") == "PENDING", 1)
        .otherwise(0)
    ).alias("pending_transactions"),

    F.countDistinct("account_id").alias(
        "transacting_accounts"
    ),

    F.sum("amount_pence").alias(
        "gross_attempted_amount_pence"
    ),

    F.round(
        F.avg("ingestion_latency_seconds"), 2
    ).alias("average_latency_seconds")

).withColumn(
    "success_rate_percent",
    F.round(
        F.col("successful_transactions")
        / F.col("total_transactions") * 100,
        2
    )
).withColumn(
    "gross_attempted_amount_gbp",
    (
        F.col("gross_attempted_amount_pence")
        .cast("decimal(24,2)") / 100
    ).cast("decimal(24,2)")
)

display(banking_kpis)

print("[PASS] Banking KPIs calculated")

# COMMAND ----------

kpi_result = banking_kpis.first().asDict()

assert len(banking_dfs) == 8

assert kpi_result["total_transactions"] == 10000

assert (
    kpi_result["successful_transactions"]
    + kpi_result["failed_transactions"]
    + kpi_result["pending_transactions"]
) == kpi_result["total_transactions"]

assert recovered_count == original_count

assert transactions_enriched.filter(
    F.col("amount_band").isNull()
).count() == 0

assert (
    amount_band_summary
    .agg(F.sum("transaction_count"))
    .first()[0]
) == 10000

print("=" * 65)
print("BANKOPS AI - SPARK TRANSFORMATIONS AND ACTIONS")
print("=" * 65)

for key, value in kpi_result.items():
    print(f"{key}: {value}")

print("\nColumn projection: PASS")
print("Transaction filtering: PASS")
print("Financial transformations: PASS")
print("Conditional classification: PASS")
print("Distinct value analysis: PASS")
print("Duplicate recovery: PASS")
print("Aggregation reconciliation: PASS")

print("\n[PASS] Phase 7.4 completed")

# COMMAND ----------

