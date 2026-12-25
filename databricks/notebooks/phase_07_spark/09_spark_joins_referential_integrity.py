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
        raise ValueError("Unsupported format")

    banking_dfs[entity] = df

    print(f"[PASS] Loaded {entity}")

customers = banking_dfs["customers"]
accounts = banking_dfs["accounts"]
transactions = banking_dfs["transactions"]
branches = banking_dfs["branches"]
payments = banking_dfs["card_payments"]
loans = banking_dfs["loans"]
settlements = banking_dfs["settlements"]

assert len(banking_dfs) == 8

print("[PASS] All banking DataFrames initialized")

# COMMAND ----------

primary_keys = {
    "branches": "branch_id",
    "customers": "customer_id",
    "accounts": "account_id",
    "transactions": "transaction_id",
    "card_payments": "payment_id",
    "loans": "loan_id",
    "settlements": "settlement_id",
    "customer_changes": "event_id",
}

primary_key_results = []

for entity, key in primary_keys.items():

    df = banking_dfs[entity]

    metrics = df.agg(
        F.count("*").alias("total_records"),
        F.countDistinct(key).alias("unique_keys"),
        F.count(
            F.when(F.col(key).isNull(), 1)
        ).alias("null_keys")
    ).first()

    valid = (
        metrics["total_records"]
        == metrics["unique_keys"]
        and metrics["null_keys"] == 0
    )

    primary_key_results.append({
        "entity": entity,
        "primary_key": key,
        "total_records": metrics["total_records"],
        "unique_keys": metrics["unique_keys"],
        "null_keys": metrics["null_keys"],
        "status": "PASS" if valid else "FAIL",
    })

display(
    spark.createDataFrame(
        primary_key_results
    ).orderBy("entity")
)

assert all(
    row["status"] == "PASS"
    for row in primary_key_results
)

print("[PASS] All banking primary keys validated")

# COMMAND ----------

transaction_accounts = transactions.join(
    accounts.select(
        "account_id",
        "customer_id",
        "branch_id",
        "account_type"
    ),
    on="account_id",
    how="inner"
)

display(
    transaction_accounts.select(
        "transaction_id",
        "account_id",
        "customer_id",
        "account_type",
        "amount_pence",
        "status"
    ).limit(10)
)

inner_join_count = transaction_accounts.count()

print("Original transactions:", transactions.count())
print("Joined transactions:", inner_join_count)

assert inner_join_count == 10000

print("[PASS] Inner join validated")

# COMMAND ----------

account_lookup = accounts.select(
    "account_id",
    "customer_id",
    "account_type"
).withColumn(
    "account_found",
    F.lit(True)
)

left_joined = transactions.join(
    account_lookup,
    on="account_id",
    how="left"
)

unmatched_accounts = left_joined.filter(
    F.col("account_found").isNull()
).count()

left_join_count = left_joined.count()

print("Left joined records:", left_join_count)
print("Unmatched accounts:", unmatched_accounts)

assert left_join_count == 10000
assert unmatched_accounts == 0

print("[PASS] Left join validated")

# COMMAND ----------

account_activity = transactions.groupBy(
    "account_id"
).agg(
    F.count("*").alias("transaction_count")
)

right_joined = account_activity.join(
    accounts.select(
        "account_id",
        "account_type",
        "status"
    ),
    on="account_id",
    how="right"
)

right_joined = right_joined.fillna({
    "transaction_count": 0
})

inactive_activity_accounts = right_joined.filter(
    F.col("transaction_count") == 0
)

display(inactive_activity_accounts.limit(10))

no_transaction_count = (
    inactive_activity_accounts.count()
)

print("Total accounts:", right_joined.count())

print(
    "Accounts without transactions:",
    no_transaction_count
)

assert right_joined.count() == 2000
assert no_transaction_count == 340

print("[PASS] Right join validated")

# COMMAND ----------

transaction_account_ids = (
    transactions
    .select("account_id")
    .distinct()
    .withColumn("in_transactions", F.lit(True))
)

master_account_ids = (
    accounts
    .select("account_id")
    .withColumn("in_accounts", F.lit(True))
)

full_joined = transaction_account_ids.join(
    master_account_ids,
    on="account_id",
    how="full_outer"
)

full_joined = full_joined.withColumn(
    "match_status",

    F.when(
        F.col("in_transactions").isNotNull()
        & F.col("in_accounts").isNotNull(),
        "MATCHED"
    )
    .when(
        F.col("in_transactions").isNotNull(),
        "TRANSACTION_ONLY"
    )
    .otherwise("ACCOUNT_ONLY")
)

display(
    full_joined.groupBy("match_status").count()
)

transaction_only_count = full_joined.filter(
    F.col("match_status") == "TRANSACTION_ONLY"
).count()

assert full_joined.count() == 2000
assert transaction_only_count == 0

print("[PASS] Full outer join validated")

# COMMAND ----------

valid_transactions = transactions.join(
    accounts.select("account_id"),
    on="account_id",
    how="left_semi"
)

# Restore the original column order
valid_transactions = valid_transactions.select(
    *transactions.columns
)

semi_join_count = valid_transactions.count()

print("Valid transactions:", semi_join_count)

print("Original columns:", len(transactions.columns))

print("Semi join columns:", len(valid_transactions.columns))

assert semi_join_count == 10000

assert valid_transactions.schema.simpleString() == (
    transactions.schema.simpleString()
)

print("Column names and order: MATCH")
print("Column data types: MATCH")

print("[PASS] Left semi join validated")

# COMMAND ----------

orphan_transactions = transactions.join(
    accounts.select("account_id"),
    on="account_id",
    how="left_anti"
)

orphan_count = orphan_transactions.count()

print("Orphan transactions:", orphan_count)

assert orphan_count == 0

print("[PASS] Left anti join validated")

# COMMAND ----------

foreign_keys = [
    ("accounts", "customer_id", "customers", "customer_id"),
    ("accounts", "branch_id", "branches", "branch_id"),
    ("transactions", "account_id", "accounts", "account_id"),
    ("card_payments", "account_id", "accounts", "account_id"),
    ("loans", "customer_id", "customers", "customer_id"),
    ("settlements", "payment_id", "card_payments", "payment_id"),
]

foreign_key_results = []

for child, child_key, parent, parent_key in foreign_keys:

    child_df = banking_dfs[child]

    parent_df = banking_dfs[parent].select(
        F.col(parent_key).alias(child_key)
    )

    orphan_df = child_df.join(
        parent_df,
        on=child_key,
        how="left_anti"
    )

    missing_references = orphan_df.count()

    foreign_key_results.append({
        "child_entity": child,
        "foreign_key": child_key,
        "parent_entity": parent,
        "missing_references": missing_references,
        "status": (
            "PASS"
            if missing_references == 0
            else "FAIL"
        )
    })

display(
    spark.createDataFrame(foreign_key_results)
)

assert len(foreign_key_results) == 6

assert all(
    row["status"] == "PASS"
    for row in foreign_key_results
)

print("[PASS] All six foreign key relationships validated")

# COMMAND ----------

orphan_sample = (
    transactions
    .orderBy("transaction_id")
    .limit(1)
    .withColumn(
        "transaction_id",
        F.lit("CHAOS_ORPHAN_TXN_001")
    )
    .withColumn(
        "account_id",
        F.lit("NON_EXISTENT_ACCOUNT")
    )
)

corrupted_transactions = transactions.unionByName(
    orphan_sample
)

detected_orphans = corrupted_transactions.join(
    accounts.select("account_id"),
    on="account_id",
    how="left_anti"
)

display(detected_orphans)

detected_orphan_count = detected_orphans.count()

print(
    "Corrupted records:",
    corrupted_transactions.count()
)

print("Detected orphans:", detected_orphan_count)

assert corrupted_transactions.count() == 10001
assert detected_orphan_count == 1

print("[PASS] Orphan transaction incident detected")

# COMMAND ----------

# Create quarantine DataFrame
quarantine_df = detected_orphans.withColumn(
    "rejection_reason",
    F.lit("INVALID_ACCOUNT_REFERENCE")
)

# Recover valid transactions
recovered_transactions = corrupted_transactions.join(
    accounts.select("account_id"),
    on="account_id",
    how="left_semi"
)

# Restore original column order
recovered_transactions = recovered_transactions.select(
    *transactions.columns
)

# Calculate record counts
original_count = transactions.count()
corrupted_count = corrupted_transactions.count()
recovered_count = recovered_transactions.count()
quarantine_count = quarantine_df.count()

# Validate record-level equality
recovered_only_count = recovered_transactions.exceptAll(
    transactions
).count()

original_only_count = transactions.exceptAll(
    recovered_transactions
).count()

# Validate financial reconciliation
original_amount = transactions.agg(
    F.sum("amount_pence")
).first()[0]

recovered_amount = recovered_transactions.agg(
    F.sum("amount_pence")
).first()[0]

recovery_financial_difference = (
    original_amount - recovered_amount
)

# Display quarantined record
display(quarantine_df)

# Print diagnostics before assertions
print("=" * 65)
print("BANKOPS AI - QUARANTINE AND RECOVERY")
print("=" * 65)

print("Original records:", original_count)
print("Corrupted records:", corrupted_count)
print("Recovered records:", recovered_count)
print("Quarantined records:", quarantine_count)

print("Recovered-only records:", recovered_only_count)
print("Original-only records:", original_only_count)

print("Original amount (pence):", original_amount)
print("Recovered amount (pence):", recovered_amount)

print(
    "Financial difference (pence):",
    recovery_financial_difference
)

# Final validation
assert original_count == 10000, "Original count mismatch"

assert corrupted_count == 10001, "Corrupted count mismatch"

assert recovered_count == 10000, "Recovery count mismatch"

assert quarantine_count == 1, "Quarantine count mismatch"

assert (
    recovered_count + quarantine_count == corrupted_count
), "Record reconciliation failed"

assert recovered_only_count == 0, "Unexpected recovered records"

assert original_only_count == 0, "Original records missing"

assert recovery_financial_difference == 0, (
    "Financial reconciliation failed"
)

assert (
    recovered_transactions.schema.simpleString()
    == transactions.schema.simpleString()
), "Schema mismatch"

print("\nRecord reconciliation: PASS")
print("Schema validation: PASS")
print("Record-level equality: PASS")
print("Financial reconciliation: PASS")

print("\n[PASS] Controlled quarantine and recovery validated")

# COMMAND ----------

transaction_branch_keys = transaction_accounts.select(
    "transaction_id",
    "account_id",
    "branch_id",
    "amount_pence",
    "status"
)

branch_lookup = branches.select(
    "branch_id",
    "branch_name",
    "city"
)

standard_join = transaction_branch_keys.join(
    branch_lookup,
    on="branch_id",
    how="inner"
)

broadcast_joined = transaction_branch_keys.join(
    F.broadcast(branch_lookup),
    on="branch_id",
    how="inner"
)

display(broadcast_joined.limit(10))

assert broadcast_joined.count() == 10000

assert standard_join.exceptAll(
    broadcast_joined
).count() == 0

assert broadcast_joined.exceptAll(
    standard_join
).count() == 0

print("[PASS] Broadcast join results validated")

# COMMAND ----------

print("=" * 60)
print("STANDARD JOIN EXECUTION PLAN")
print("=" * 60)

standard_join.explain(mode="formatted")

print("=" * 60)
print("BROADCAST JOIN EXECUTION PLAN")
print("=" * 60)

broadcast_joined.explain(mode="formatted")

# COMMAND ----------

source_metrics = transactions.agg(
    F.count("*").alias("record_count"),
    F.sum("amount_pence").alias("total_pence")
).first()

joined_metrics = broadcast_joined.agg(
    F.count("*").alias("record_count"),
    F.sum("amount_pence").alias("total_pence")
).first()

record_difference = (
    source_metrics["record_count"]
    - joined_metrics["record_count"]
)

financial_difference = (
    source_metrics["total_pence"]
    - joined_metrics["total_pence"]
)

print("Source records:", source_metrics["record_count"])
print("Joined records:", joined_metrics["record_count"])

print("Source amount:", source_metrics["total_pence"])
print("Joined amount:", joined_metrics["total_pence"])

print("Record difference:", record_difference)
print("Financial difference:", financial_difference)

assert record_difference == 0
assert financial_difference == 0

assert joined_metrics["total_pence"] == 497476727

print("[PASS] Post-join financial reconciliation validated")

# COMMAND ----------

assert all(
    row["status"] == "PASS"
    for row in primary_key_results
)

assert all(
    row["status"] == "PASS"
    for row in foreign_key_results
)

assert inner_join_count == 10000
assert left_join_count == 10000
assert semi_join_count == 10000

assert orphan_count == 0
assert detected_orphan_count == 1

assert recovered_count == 10000
assert quarantine_count == 1

assert record_difference == 0
assert financial_difference == 0

print("=" * 65)
print("BANKOPS AI - SPARK JOINS AND REFERENTIAL INTEGRITY")
print("=" * 65)

print("Banking entities:", len(banking_dfs))
print("Primary keys validated:", len(primary_key_results))
print("Foreign keys validated:", len(foreign_key_results))
print("Original transactions:", source_metrics["record_count"])
print("Joined transactions:", joined_metrics["record_count"])
print("Accounts without transactions:", no_transaction_count)
print("Original orphan records:", orphan_count)
print("Injected orphan records detected:", detected_orphan_count)
print("Recovered records:", recovered_count)
print("Quarantined records:", quarantine_count)
print("Record difference:", record_difference)
print("Financial difference (pence):", financial_difference)

print("\nPrimary key validation: PASS")
print("Foreign key validation: PASS")
print("Inner join: PASS")
print("Left join: PASS")
print("Right join: PASS")
print("Full outer join: PASS")
print("Left semi join: PASS")
print("Left anti join: PASS")
print("Broadcast join result validation: PASS")
print("Incident detection: PASS")
print("Controlled recovery: PASS")
print("Financial reconciliation: PASS")

print("\n[PASS] Phase 7.7 completed")

# COMMAND ----------

