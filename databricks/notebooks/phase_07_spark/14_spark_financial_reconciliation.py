# Databricks notebook source
import json

from pathlib import Path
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
record_results = []

for entry in manifest["files"]:
    entity = entry["entity"]
    schema = spark.table(f"bankops.bronze.{entity}").schema
    path = str(BATCH_PATH / entry["relative_path"])

    reader = spark.read.schema(schema).option("mode", "FAILFAST")

    df = (
        reader.option("header", True)
        .option("enforceSchema", False).csv(path)
        if entry["format"] == "csv"
        else reader.json(path)
    )

    banking_dfs[entity] = df

    actual = df.count()
    expected = entry["record_count"]

    record_results.append({
        "entity": entity,
        "expected": expected,
        "actual": actual,
        "difference": actual - expected
    })

    assert actual == expected, f"Record mismatch: {entity}"

transactions = banking_dfs["transactions"]
accounts = banking_dfs["accounts"]
payments = banking_dfs["card_payments"]
settlements = banking_dfs["settlements"]

total_records = sum(r["actual"] for r in record_results)

assert len(banking_dfs) == 8
assert total_records == 23251

display(spark.createDataFrame(record_results))

print("Banking entities:", len(banking_dfs))
print("Total reconciled records:", total_records)
print("[PASS] Source record reconciliation completed")

# COMMAND ----------

# Successful financial movements only
movements = transactions.groupBy("account_id").agg(
    F.sum(
        F.when(
            (F.col("status") == "SUCCESS")
            & (F.col("direction") == "CREDIT"),
            F.col("amount_pence")
        ).otherwise(0)
    ).alias("credit_pence"),

    F.sum(
        F.when(
            (F.col("status") == "SUCCESS")
            & (F.col("direction") == "DEBIT"),
            F.col("amount_pence")
        ).otherwise(0)
    ).alias("debit_pence")
)

account_reconciliation = (
    accounts.select("account_id", "opening_balance_pence")
    .join(movements, "account_id", "left")
    .fillna({"credit_pence": 0, "debit_pence": 0})
    .withColumn(
        "closing_balance_pence",
        F.col("opening_balance_pence")
        + F.col("credit_pence")
        - F.col("debit_pence")
    )
)

balance_metrics = account_reconciliation.agg(
    F.count("*").alias("accounts"),
    F.sum("opening_balance_pence").alias("opening"),
    F.sum("credit_pence").alias("credits"),
    F.sum("debit_pence").alias("debits"),
    F.sum("closing_balance_pence").alias("closing")
).first().asDict()

balance_difference = (
    balance_metrics["opening"]
    + balance_metrics["credits"]
    - balance_metrics["debits"]
    - balance_metrics["closing"]
)

orphan_transactions = transactions.join(
    accounts.select("account_id"),
    "account_id",
    "left_anti"
).count()

negative_closing_balances = account_reconciliation.filter(
    F.col("closing_balance_pence") < 0
).count()

# Reconcile against verified generator totals
assert balance_metrics["accounts"] == 2000
assert balance_metrics["opening"] == 1119243151
assert balance_metrics["credits"] == 312521778
assert balance_metrics["debits"] == 103650565
assert balance_metrics["closing"] == 1328114364
assert balance_difference == 0
assert orphan_transactions == 0
assert negative_closing_balances == 0

display(account_reconciliation.limit(20))

for key, value in balance_metrics.items():
    print(f"{key}: {value}")

print("Orphan transactions:", orphan_transactions)
print("Negative closing balances:", negative_closing_balances)
print("Financial difference:", balance_difference)

print("[PASS] Account balance reconciliation completed")

# COMMAND ----------

def reconcile_settlements(payment_df, settlement_df):

    payment_lookup = payment_df.select(
        "payment_id",
        F.col("amount_pence").alias("payment_amount"),
        F.col("currency").alias("payment_currency"),
        "payment_status",
        "payment_timestamp",
        F.lit(True).alias("payment_found")
    )

    joined = settlement_df.join(
        payment_lookup, "payment_id", "left"
    )

    rules = {
        "PAYMENT_NOT_FOUND":
            F.col("payment_found").isNull(),

        "GROSS_AMOUNT_MISMATCH":
            F.col("payment_found").isNotNull()
            & ~F.col("gross_amount_pence").eqNullSafe(
                F.col("payment_amount")
            ),

        "CURRENCY_MISMATCH":
            F.col("payment_found").isNotNull()
            & ~F.col("currency").eqNullSafe(
                F.col("payment_currency")
            ),

        "INVALID_SETTLEMENT_FEE":
            (F.col("fee_pence") < 0)
            | (F.col("fee_pence") > F.col("gross_amount_pence")),

        "NET_AMOUNT_MISMATCH":
            ~F.col("net_amount_pence").eqNullSafe(
                F.col("gross_amount_pence") - F.col("fee_pence")
            ),

        "PAYMENT_NOT_APPROVED":
            (F.col("settlement_status") == "SETTLED")
            & F.col("payment_found").isNotNull()
            & (F.col("payment_status") != "APPROVED"),

        "INVALID_SETTLEMENT_TIMESTAMP":
            F.col("settlement_timestamp")
            < F.col("payment_timestamp")
    }

    validated = joined.withColumn(
        "rejection_reasons",
        F.filter(
            F.array(*[
                F.when(condition, F.lit(code))
                for code, condition in rules.items()
            ]),
            lambda x: x.isNotNull()
        )
    )

    duplicates = (
        settlement_df
        .filter(F.col("settlement_status") == "SETTLED")
        .groupBy("payment_id")
        .count()
        .filter(F.col("count") > 1)
    )

    return {
        "matched": validated.filter(
            F.size("rejection_reasons") == 0
        ),
        "exceptions": validated.filter(
            F.size("rejection_reasons") > 0
        ),
        "duplicates": duplicates
    }


# Validate payment primary keys
assert payments.select("payment_id").distinct().count() == payments.count()
assert payments.filter(F.col("payment_id").isNull()).count() == 0

# Validate original settlements
reconciliation = reconcile_settlements(payments, settlements)

matched_count = reconciliation["matched"].count()
exception_count = reconciliation["exceptions"].count()
duplicate_count = reconciliation["duplicates"].count()

settlement_metrics = (
    settlements
    .filter(F.col("settlement_status") == "SETTLED")
    .agg(
        F.count("*").alias("completed"),
        F.sum("gross_amount_pence").alias("gross"),
        F.sum("fee_pence").alias("fees"),
        F.sum("net_amount_pence").alias("net")
    )
    .first().asDict()
)

settlement_difference = (
    settlement_metrics["gross"]
    - settlement_metrics["fees"]
    - settlement_metrics["net"]
)

assert matched_count == 4526
assert exception_count == 0
assert duplicate_count == 0
assert settlement_metrics["completed"] == 4398
assert settlement_difference == 0

display(
    settlements.groupBy("settlement_status")
    .count().orderBy("settlement_status")
)

print("Matched settlement records:", matched_count)
print("Financial exceptions:", exception_count)
print("Duplicate completed settlements:", duplicate_count)

for key, value in settlement_metrics.items():
    print(f"{key}: {value}")

print("Settlement financial difference:", settlement_difference)
print("[PASS] Payment and settlement reconciliation completed")

# COMMAND ----------

# Controlled incident sample
sample = (
    settlements
    .filter(F.col("settlement_status") == "SETTLED")
    .orderBy("settlement_id")
    .limit(1)
)

# Five independent corruption scenarios
incidents = {
    "GROSS_AMOUNT_MISMATCH":
        sample.withColumn(
            "gross_amount_pence",
            F.col("gross_amount_pence") + 100
        ),

    "NET_AMOUNT_MISMATCH":
        sample.withColumn(
            "net_amount_pence",
            F.col("net_amount_pence") + 100
        ),

    "PAYMENT_NOT_FOUND":
        sample.withColumn(
            "payment_id", F.lit("NON_EXISTENT_PAYMENT")
        ),

    "CURRENCY_MISMATCH":
        sample.withColumn("currency", F.lit("USD")),

    "INVALID_SETTLEMENT_FEE":
        sample.withColumn(
            "fee_pence",
            F.col("gross_amount_pence") + 100
        )
}

incident_results = []

for expected_rule, corrupted in incidents.items():

    result = reconcile_settlements(payments, corrupted)

    detected = result["exceptions"].filter(
        F.array_contains("rejection_reasons", expected_rule)
    ).count()

    assert detected == 1, f"Undetected incident: {expected_rule}"

    incident_results.append({
        "incident": expected_rule,
        "detected": detected,
        "status": "PASS"
    })

# Duplicate completed settlement experiment
duplicate_sample = sample.withColumn(
    "settlement_id", F.lit("CHAOS_DUPLICATE_SETTLEMENT")
)

duplicate_result = reconcile_settlements(
    payments,
    sample.unionByName(duplicate_sample)
)

assert duplicate_result["duplicates"].count() == 1

incident_results.append({
    "incident": "DUPLICATE_COMPLETED_SETTLEMENT",
    "detected": 1,
    "status": "PASS"
})

# Settlement SLA monitoring using dataset reference time
reference_time = F.to_timestamp(
    F.lit(manifest["reference_timestamp"])
)

sla_seconds = 72 * 3600

approved_payments = payments.filter(
    F.col("payment_status") == "APPROVED"
)

missing_settlements = approved_payments.join(
    settlements.select("payment_id").distinct(),
    "payment_id",
    "left_anti"
)

overdue_missing = missing_settlements.filter(
    reference_time.cast("long")
    - F.col("payment_timestamp").cast("long")
    > sla_seconds
).count()

awaiting_settlement = missing_settlements.count() - overdue_missing

pending_overdue = (
    settlements
    .filter(F.col("settlement_status") == "PENDING")
    .join(
        payments.select("payment_id", "payment_timestamp"),
        "payment_id"
    )
    .filter(
        reference_time.cast("long")
        - F.col("payment_timestamp").cast("long")
        > sla_seconds
    )
    .count()
)

failed_settlements = settlements.filter(
    F.col("settlement_status") == "FAILED"
).count()

operational_issues = (
    overdue_missing + pending_overdue + failed_settlements
)

display(spark.createDataFrame(incident_results))

# Final validation
assert total_records == 23251
assert balance_difference == 0
assert settlement_difference == 0
assert exception_count == 0
assert duplicate_count == 0
assert len(incident_results) == 6
assert all(r["status"] == "PASS" for r in incident_results)

print("=" * 65)
print("BANKOPS AI - DISTRIBUTED FINANCIAL RECONCILIATION")
print("=" * 65)

print("Banking entities:", len(banking_dfs))
print("Source records reconciled:", total_records)
print("Accounts reconciled:", balance_metrics["accounts"])
print("Closing balance (pence):", balance_metrics["closing"])
print("Account financial difference:", balance_difference)

print("Settlement records matched:", matched_count)
print("Completed settlements:", settlement_metrics["completed"])
print("Settlement gross (pence):", settlement_metrics["gross"])
print("Settlement fees (pence):", settlement_metrics["fees"])
print("Settlement net (pence):", settlement_metrics["net"])
print("Settlement financial difference:", settlement_difference)

print("Original financial exceptions:", exception_count)
print("Original duplicate settlements:", duplicate_count)

print("Overdue missing settlements:", overdue_missing)
print("Awaiting settlement:", awaiting_settlement)
print("Overdue pending settlements:", pending_overdue)
print("Failed settlements:", failed_settlements)
print("Operational issues:", operational_issues)

print("Injected incidents:", len(incident_results))
print("Detected incidents:", sum(r["detected"] for r in incident_results))

print("\nSource record reconciliation: PASS")
print("Account balance reconciliation: PASS")
print("Payment reconciliation: PASS")
print("Settlement fee reconciliation: PASS")
print("Referential integrity: PASS")
print("Duplicate settlement detection: PASS")
print("Financial incident detection: PASS")
print("Operational SLA monitoring: PASS")

print("\n[PASS] Phase 7.12 completed")

# COMMAND ----------

