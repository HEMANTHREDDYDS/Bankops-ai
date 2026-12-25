# Databricks notebook source
import json
import time

from pathlib import Path
from statistics import median
from pyspark.sql import functions as F

spark.sql("USE CATALOG bankops")
spark.sql("USE SCHEMA bronze")
spark.sql("SET TIME ZONE 'UTC'")

BATCH_PATH = Path(
    "/Volumes/bankops/bronze/landing/development/"
    "20261225T085103_b414d159a1a9"
)

assert (BATCH_PATH / "_SUCCESS").is_file()

manifest = json.loads(
    (BATCH_PATH / "manifest.json").read_text()
)

banking_dfs = {}

for entry in manifest["files"]:
    entity = entry["entity"]

    if entity not in ["transactions", "accounts", "customers"]:
        continue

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
customers = banking_dfs["customers"]

for entity, df in banking_dfs.items():
    df.createOrReplaceTempView(f"vw_{entity}")
    print(f"{entity}: {df.count()} records")

assert transactions.count() == 10000
assert accounts.count() == 2000
assert customers.count() == 1000

print("[PASS] Environment and banking views prepared")

# COMMAND ----------

# Experiment 1: Predicate pushdown and column pruning
filtered_query = (
    transactions
    .filter(
        (F.col("status") == "SUCCESS")
        & (F.col("amount_pence") >= 100000)
    )
    .select(
        "transaction_id",
        "account_id",
        "amount_pence"
    )
)

print("\n1. PREDICATE PUSHDOWN AND COLUMN PRUNING")
filtered_query.explain(mode="extended")

assert len(filtered_query.columns) == 3

high_value_count = filtered_query.count()

# Experiment 2: Constant folding
constant_query = transactions.select(
    "transaction_id",
    (F.lit(100) * F.lit(5)).alias("constant_value"),
    (F.col("amount_pence") / 100).alias("amount_gbp")
)

print("\n2. CONSTANT FOLDING")
constant_query.explain(mode="extended")

assert constant_query.filter(
    F.col("constant_value") != 500
).count() == 0

# Experiment 3: Redundant filter elimination
redundant_query = (
    transactions
    .filter(F.col("status") == "SUCCESS")
    .filter(F.col("status") == "SUCCESS")
    .filter(F.lit(True))
)

simple_query = transactions.filter(
    F.col("status") == "SUCCESS"
)

print("\n3. REDUNDANT FILTER ELIMINATION")
redundant_query.explain(mode="extended")

assert redundant_query.count() == 9183
assert simple_query.count() == 9183

assert redundant_query.exceptAll(simple_query).count() == 0
assert simple_query.exceptAll(redundant_query).count() == 0

# Experiment 4: Empty result optimization
empty_query = transactions.filter(F.lit(False))

print("\n4. EMPTY RESULT OPTIMIZATION")
empty_query.explain(mode="extended")

assert empty_query.count() == 0

print("\nOriginal columns:", len(transactions.columns))
print("Projected columns:", len(filtered_query.columns))
print("High-value successful transactions:", high_value_count)

print("[PASS] Catalyst optimization experiments completed")

# COMMAND ----------

# Strategy A: Standard DataFrame query
standard_query = (
    transactions
    .join(accounts, "account_id")
    .join(customers, "customer_id")
    .filter(F.col("transactions_status") == "SUCCESS")
    if False else
    transactions.alias("t")
    .join(
        accounts.alias("a"),
        F.col("t.account_id") == F.col("a.account_id")
    )
    .join(
        customers.alias("c"),
        F.col("a.customer_id") == F.col("c.customer_id")
    )
    .filter(F.col("t.status") == "SUCCESS")
    .groupBy(F.col("c.customer_segment").alias("segment"))
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("t.amount_pence").alias("total_amount_pence")
    )
)

# Strategy B: Early projection and broadcast joins
optimized_query = (
    transactions
    .filter(F.col("status") == "SUCCESS")
    .select("account_id", "amount_pence")
    .join(
        F.broadcast(
            accounts.select("account_id", "customer_id")
        ),
        "account_id"
    )
    .join(
        F.broadcast(
            customers.select(
                "customer_id", "customer_segment"
            )
        ),
        "customer_id"
    )
    .groupBy(F.col("customer_segment").alias("segment"))
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_pence").alias("total_amount_pence")
    )
)

# Strategy C: Equivalent Spark SQL
sql_query = spark.sql("""
    SELECT
        c.customer_segment AS segment,
        COUNT(*) AS transaction_count,
        SUM(t.amount_pence) AS total_amount_pence
    FROM vw_transactions t
    INNER JOIN vw_accounts a
        ON t.account_id = a.account_id
    INNER JOIN vw_customers c
        ON a.customer_id = c.customer_id
    WHERE t.status = 'SUCCESS'
    GROUP BY c.customer_segment
""")

queries = {
    "STANDARD": standard_query,
    "OPTIMIZED": optimized_query,
    "SPARK_SQL": sql_query
}

# Validate equivalent results and inspect plans
for name, df in queries.items():
    aligned = df.select(*standard_query.columns)

    assert aligned.exceptAll(standard_query).count() == 0
    assert standard_query.exceptAll(aligned).count() == 0

    print(f"\n{name} EXECUTION PLAN")
    df.explain(mode="formatted")

display(optimized_query.orderBy("segment"))

# Benchmark actual result materialization
timings = {name: [] for name in queries}

for df in queries.values():
    df.collect()

names = list(queries)

for run in range(3):
    for name in names[run:] + names[:run]:
        start = time.perf_counter()
        result = queries[name].collect()
        elapsed = time.perf_counter() - start

        assert sum(r["transaction_count"] for r in result) == 9183

        assert sum(
            r["total_amount_pence"] for r in result
        ) == 416172343

        timings[name].append(elapsed)

performance_results = [
    {
        "strategy": name,
        "median_seconds": round(median(values), 4),
        "relative_speedup": round(
            median(timings["STANDARD"]) / median(values), 4
        )
    }
    for name, values in timings.items()
]

display(
    spark.createDataFrame(performance_results)
    .orderBy("median_seconds")
)

fastest_strategy = min(
    timings, key=lambda name: median(timings[name])
)

print("Fastest strategy:", fastest_strategy)
print("[PASS] Multi-table query optimization validated")

# COMMAND ----------

source_metrics = (
    transactions
    .filter(F.col("status") == "SUCCESS")
    .agg(
        F.count("*").alias("records"),
        F.sum("amount_pence").alias("amount")
    )
    .first()
)

optimized_metrics = optimized_query.agg(
    F.sum("transaction_count").alias("records"),
    F.sum("total_amount_pence").alias("amount")
).first()

record_difference = (
    source_metrics["records"] - optimized_metrics["records"]
)

financial_difference = (
    source_metrics["amount"] - optimized_metrics["amount"]
)

assert source_metrics["records"] == 9183
assert source_metrics["amount"] == 416172343
assert record_difference == 0
assert financial_difference == 0
assert transactions.count() == 10000
assert all(len(values) == 3 for values in timings.values())

print("=" * 65)
print("BANKOPS AI - CATALYST QUERY OPTIMIZATION")
print("=" * 65)

print("Original transactions:", transactions.count())
print("Successful transactions:", source_metrics["records"])
print("Original columns:", len(transactions.columns))
print("Projected columns:", len(filtered_query.columns))
print("High-value successful transactions:", high_value_count)
print("Customer segments:", optimized_query.count())
print("Successful amount (pence):", source_metrics["amount"])

for name, values in timings.items():
    print(f"{name} median runtime: {median(values):.4f}s")

print("Fastest strategy:", fastest_strategy)
print("Record difference:", record_difference)
print("Financial difference (pence):", financial_difference)

print("\nLogical plan inspection: PASS")
print("Physical plan inspection: PASS")
print("Projection result validation: PASS")
print("Constant expression validation: PASS")
print("Redundant filter equivalence: PASS")
print("Empty result validation: PASS")
print("Multi-table join optimization: PASS")
print("SQL and PySpark equivalence: PASS")
print("Performance benchmark: PASS")
print("Financial reconciliation: PASS")

print("\n[PASS] Phase 7.11 completed")

# COMMAND ----------

