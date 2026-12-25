# Databricks notebook source
# MAGIC %md
# MAGIC Landing zone inventory

# COMMAND ----------

from pathlib import Path

batch_path = Path(
    "/Volumes/bankops/bronze/landing/"
    "development/20261225T085103_b414d159a1a9"
)

assert batch_path.is_dir()
assert (batch_path / "_SUCCESS").is_file()

files = sorted(
    path
    for path in batch_path.rglob("*")
    if path.is_file()
)

for path in files:
    print(
        path.relative_to(batch_path),
        path.stat().st_size,
        "bytes",
    )

assert len(files) == 10

print("[PASS] Landing batch inventory verified")

# COMMAND ----------

import hashlib
import json

manifest = json.loads(
    (batch_path / "manifest.json").read_text()
)

results = []

for entry in manifest["files"]:

    path = batch_path / entry["relative_path"]

    digest = hashlib.sha256()

    with path.open("rb") as stream:
        for chunk in iter(
            lambda: stream.read(1024 * 1024),
            b"",
        ):
            digest.update(chunk)

    checksum_match = (
        digest.hexdigest() == entry["sha256"]
    )

    size_match = (
        path.stat().st_size == entry["size_bytes"]
    )

    results.append({
        "entity": entry["entity"],
        "records": entry["record_count"],
        "checksum_match": checksum_match,
        "size_match": size_match,
        "status": (
            "PASS"
            if checksum_match and size_match
            else "FAIL"
        ),
    })

display(spark.createDataFrame(results))

assert all(
    result["status"] == "PASS"
    for result in results
)

print("[PASS] All eight remote data files verified")

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")

results = []

for entry in manifest["files"]:

    path = str(
        batch_path / entry["relative_path"]
    )

    if entry["format"] == "csv":
        df = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .csv(path)
        )
    else:
        df = (
            spark.read
            .option("mode", "FAILFAST")
            .json(path)
        )

    actual_count = df.count()

    results.append({
        "entity": entry["entity"],
        "expected_records": entry["record_count"],
        "actual_records": actual_count,
        "difference": (
            actual_count - entry["record_count"]
        ),
        "status": (
            "PASS"
            if actual_count == entry["record_count"]
            else "FAIL"
        ),
    })

display(spark.createDataFrame(results))

assert sum(
    result["actual_records"]
    for result in results
) == 23251

assert all(
    result["status"] == "PASS"
    for result in results
)

print("[PASS] All Spark source record counts reconciled")

# COMMAND ----------

import json
import sys
from pathlib import Path
from datetime import datetime, timezone

spark.sql("USE CATALOG bankops")
spark.sql("USE SCHEMA bronze")
spark.sql("SET TIME ZONE 'UTC'")

print("=" * 65)
print("BANKOPS AI - SPARK ENVIRONMENT")
print("=" * 65)

print("Python version:", sys.version.split()[0])
print("Spark version:", spark.version)
print("Execution time:", datetime.now(timezone.utc))

display(
    spark.sql("""
        SELECT
            current_catalog() AS catalog,
            current_schema() AS schema,
            current_timezone() AS timezone
    """)
)

print("[PASS] Spark environment initialized")

# COMMAND ----------

test_df = spark.range(1, 11)

display(test_df)

assert test_df.count() == 10

print("[PASS] Spark DataFrame execution verified")

# COMMAND ----------

BATCH_ID = "20261225T085103_b414d159a1a9"

LANDING_ROOT = Path(
    "/Volumes/bankops/bronze/landing"
)

BATCH_PATH = (
    LANDING_ROOT
    / "development"
    / BATCH_ID
)

assert BATCH_PATH.is_dir(), "Batch directory missing"

assert (
    BATCH_PATH / "_SUCCESS"
).is_file(), "Incomplete batch"

manifest = json.loads(
    (BATCH_PATH / "manifest.json").read_text()
)

assert manifest["synthetic_only"] is True
assert manifest["quality_status"] == "PASS"
assert manifest["batch_id"] == BATCH_ID
assert manifest["total_records"] == 23251

print("Batch ID:", BATCH_ID)
print("Source records:", manifest["total_records"])
print("Source files:", manifest["total_files"])
print("Synthetic only:", manifest["synthetic_only"])

print("[PASS] Completed banking batch located")

# COMMAND ----------

files = sorted(
    path
    for path in BATCH_PATH.rglob("*")
    if path.is_file()
)

inventory = [
    {
        "relative_path": str(
            path.relative_to(BATCH_PATH)
        ),
        "size_bytes": path.stat().st_size,
    }
    for path in files
]

display(spark.createDataFrame(inventory))

assert len(files) == 10

print("Total remote files:", len(files))
print("[PASS] Remote inventory verified")

# COMMAND ----------

import hashlib

integrity_results = []

for entry in manifest["files"]:

    path = BATCH_PATH / entry["relative_path"]

    digest = hashlib.sha256()

    with path.open("rb") as stream:
        for chunk in iter(
            lambda: stream.read(1024 * 1024),
            b"",
        ):
            digest.update(chunk)

    checksum_match = (
        digest.hexdigest() == entry["sha256"]
    )

    size_match = (
        path.stat().st_size == entry["size_bytes"]
    )

    integrity_results.append({
        "entity": entry["entity"],
        "checksum_match": checksum_match,
        "size_match": size_match,
        "status": (
            "PASS"
            if checksum_match and size_match
            else "FAIL"
        ),
    })

display(
    spark.createDataFrame(integrity_results)
)

assert len(integrity_results) == 8

assert all(
    row["status"] == "PASS"
    for row in integrity_results
)

print("[PASS] All eight source file checksums verified")

# COMMAND ----------

source_dataframes = {}

for entry in manifest["files"]:

    entity = entry["entity"]

    path = str(
        BATCH_PATH / entry["relative_path"]
    )

    if entry["format"] == "csv":

        df = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .option("inferSchema", False)
            .csv(path)
        )

    elif entry["format"] == "jsonl":

        df = (
            spark.read
            .option("mode", "FAILFAST")
            .json(path)
        )

    else:
        raise ValueError(
            f"Unsupported format: {entry['format']}"
        )

    source_dataframes[entity] = df

    print(
        f"[PASS] DataFrame created: {entity}"
    )

assert len(source_dataframes) == 8

# COMMAND ----------

from pyspark.sql import functions as F

count_results = []

for entry in manifest["files"]:

    entity = entry["entity"]
    expected = entry["record_count"]

    df = source_dataframes[entity]

    actual = df.count()

    count_results.append({
        "entity": entity,
        "expected_records": expected,
        "actual_records": actual,
        "difference": actual - expected,
        "status": (
            "PASS"
            if actual == expected
            else "FAIL"
        ),
    })

count_report = spark.createDataFrame(
    count_results
)

display(count_report.orderBy("entity"))

total_records = sum(
    row["actual_records"]
    for row in count_results
)

assert total_records == manifest["total_records"]

assert all(
    row["status"] == "PASS"
    for row in count_results
)

print("Total records:", total_records)

print("[PASS] Spark source record counts reconciled")

# COMMAND ----------

transactions_df = source_dataframes["transactions"]

transactions_df.printSchema()

display(
    transactions_df.limit(10)
)

print(
    "Number of columns:",
    len(transactions_df.columns)
)

print(
    "Number of transactions:",
    transactions_df.count()
)

# COMMAND ----------

successful_transactions = (
    transactions_df
    .filter(F.col("status") == "SUCCESS")
    .select(
        "transaction_id",
        "account_id",
        "transaction_type",
        "direction",
        "amount_pence",
        "currency",
    )
)

display(
    successful_transactions.limit(10)
)

print(
    "Successful transactions:",
    successful_transactions.count()
)

# COMMAND ----------

transaction_summary = (
    transactions_df
    .groupBy("status")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_pence").alias(
            "total_amount_pence"
        ),
    )
    .withColumn(
        "total_amount_gbp",
        (
            F.col("total_amount_pence")
            .cast("decimal(24,2)") / 100
        ).cast("decimal(24,2)")
    )
    .orderBy("status")
)

display(transaction_summary)

# COMMAND ----------

transaction_summary.explain(
    mode="formatted"
)

# COMMAND ----------

assert len(source_dataframes) == 8

assert total_records == 23251

assert all(
    row["status"] == "PASS"
    for row in integrity_results
)

assert all(
    row["status"] == "PASS"
    for row in count_results
)

assert transactions_df.count() == 10000

print("=" * 60)
print("BANKOPS AI - SOURCE VALIDATION COMPLETE")
print("=" * 60)

print("Banking entities:", len(source_dataframes))
print("Total source records:", total_records)
print("Transaction records:", transactions_df.count())
print("File integrity: PASS")
print("Record reconciliation: PASS")
print("Overall status: PASS")

# COMMAND ----------

