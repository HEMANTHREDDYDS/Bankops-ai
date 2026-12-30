# Databricks notebook source
import json
import uuid
from pathlib import Path

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex

ENTITIES = [
    "branches",
    "customers",
    "accounts",
    "transactions",
    "card_payments",
    "loans",
    "settlements",
    "customer_changes",
]


def version(table_name):
    return (
        spark.sql(f"DESCRIBE HISTORY {table_name}")
        .agg(F.max("version"))
        .first()[0]
    )


silver_versions = {
    entity: version(f"bankops.silver.{entity}")
    for entity in ENTITIES
}

silver = {
    entity: spark.read
    .option("versionAsOf", silver_versions[entity])
    .table(f"bankops.silver.{entity}")
    for entity in ENTITIES
}

assert sum(frame.count() for frame in silver.values()) == 23251

transactions = silver["transactions"]


def count_where(condition):
    return F.sum(F.when(condition, 1).otherwise(0))


def amount_where(condition):
    return F.sum(
        F.when(condition, F.col("amount_pence")).otherwise(0)
    )


SUCCESS = F.col("status") == "SUCCESS"

daily_kpis = (
    transactions
    .withColumn(
        "transaction_date",
        F.to_date("transaction_timestamp"),
    )
    .groupBy("transaction_date", "currency")
    .agg(
        F.count("*").alias("total_transactions"),
        count_where(SUCCESS).alias("successful_transactions"),
        count_where(F.col("status") == "FAILED")
        .alias("failed_transactions"),
        count_where(F.col("status") == "PENDING")
        .alias("pending_transactions"),
        F.sum("amount_pence").alias("gross_attempted_amount_pence"),
        amount_where(SUCCESS).alias("successful_amount_pence"),
    )
    .withColumn(
        "success_rate_percent",
        F.round(
            F.col("successful_transactions")
            * 100.0 / F.col("total_transactions"),
            2,
        ),
    )
)

display(
    daily_kpis.orderBy(F.col("transaction_date").desc()).limit(10)
)

print("Silver entities loaded:", len(silver))
print("Daily KPI records:", daily_kpis.count())

print("[PASS] Silver snapshots loaded")
print("[PASS] Daily banking KPIs generated")
print("[PASS] Cell 1 completed")

# COMMAND ----------

account_activity = (
    transactions.groupBy("account_id")
    .agg(
        F.count("*").alias("total_transactions"),
        count_where(SUCCESS).alias("successful_transactions"),
        amount_where(
            SUCCESS & (F.col("direction") == "CREDIT")
        ).alias("successful_credits_pence"),
        amount_where(
            SUCCESS & (F.col("direction") == "DEBIT")
        ).alias("successful_debits_pence"),
    )
)

activity_columns = [
    "total_transactions",
    "successful_transactions",
    "successful_credits_pence",
    "successful_debits_pence",
]

account_balances = (
    silver["accounts"]
    .withColumnRenamed("status", "account_status")
    .join(account_activity, "account_id", "left")
    .fillna(0, subset=activity_columns)
    .join(
        silver["customers"].select(
            "customer_id", "customer_segment"
        ),
        "customer_id",
    )
    .join(
        silver["branches"].select(
            "branch_id", "branch_name", "city"
        ),
        "branch_id",
    )
    .withColumn(
        "closing_balance_pence",
        F.col("opening_balance_pence")
        + F.col("successful_credits_pence")
        - F.col("successful_debits_pence"),
    )
    .select(
        "account_id",
        "customer_id",
        "customer_segment",
        "branch_id",
        "branch_name",
        "city",
        "currency",
        "account_status",
        "opening_balance_pence",
        *activity_columns,
        "closing_balance_pence",
    )
)

assert account_balances.count() == 2000

assert account_balances.select(
    "account_id"
).distinct().count() == 2000

assert account_balances.filter(
    F.col("closing_balance_pence") < 0
).count() == 0

branch_performance = (
    account_balances
    .groupBy("branch_id", "branch_name", "city", "currency")
    .agg(
        F.count("*").alias("total_accounts"),
        count_where(F.col("account_status") == "ACTIVE")
        .alias("active_accounts"),
        F.sum("total_transactions").alias("total_transactions"),
        F.sum("successful_transactions").alias("successful_transactions"),
        F.sum("opening_balance_pence").alias("opening_balance_pence"),
        F.sum("successful_credits_pence").alias("successful_credits_pence"),
        F.sum("successful_debits_pence").alias("successful_debits_pence"),
        F.sum("closing_balance_pence").alias("closing_balance_pence"),
    )
)

display(
    branch_performance.orderBy(
        F.col("closing_balance_pence").desc()
    ).limit(10)
)

print("Reconciled accounts:", account_balances.count())
print("Branch KPI records:", branch_performance.count())

print("[PASS] Customer and branch enrichment")
print("[PASS] Account balance calculations")
print("[PASS] Branch performance analytics")
print("[PASS] Cell 2 completed")

# COMMAND ----------

loan_portfolio = (
    silver["loans"]
    .groupBy("loan_type", "status")
    .agg(
        F.count("*").alias("loan_count"),
        F.sum("principal_pence").alias("principal_pence"),
        F.sum("outstanding_balance_pence")
        .alias("outstanding_balance_pence"),
    )
    .withColumn("currency", F.lit("GBP"))
    .withColumn(
        "repaid_principal_pence",
        F.col("principal_pence")
        - F.col("outstanding_balance_pence"),
    )
)

settlement_kpis = (
    silver["settlements"]
    .groupBy("settlement_status", "currency")
    .agg(
        F.count("*").alias("settlement_count"),
        F.sum("gross_amount_pence").alias("gross_amount_pence"),
        F.sum("fee_pence").alias("fee_pence"),
        F.sum("net_amount_pence").alias("net_amount_pence"),
    )
)


def total(frame, column):
    value = frame.agg(F.sum(column)).first()[0]
    return int(value or 0)


metrics = transactions.agg(
    F.count("*").alias("total_transactions"),
    count_where(SUCCESS).alias("successful_transactions"),
    count_where(F.col("status") == "FAILED").alias("failed_transactions"),
    count_where(F.col("status") == "PENDING").alias("pending_transactions"),
    F.sum("amount_pence").alias("gross_attempted_amount_pence"),
    amount_where(SUCCESS).alias("successful_amount_pence"),
).first().asDict()

payments = silver["card_payments"]
approved = payments.filter(F.col("payment_status") == "APPROVED")

settled = silver["settlements"].filter(
    F.col("settlement_status") == "SETTLED"
)

metrics.update({
    "currency": "GBP",
    "total_customers": silver["customers"].count(),
    "total_accounts": account_balances.count(),
    "total_branches": silver["branches"].count(),
    "opening_balance_pence": total(
        account_balances, "opening_balance_pence"
    ),
    "successful_credits_pence": total(
        account_balances, "successful_credits_pence"
    ),
    "successful_debits_pence": total(
        account_balances, "successful_debits_pence"
    ),
    "closing_balance_pence": total(
        account_balances, "closing_balance_pence"
    ),
    "total_card_payments": payments.count(),
    "approved_card_payments": approved.count(),
    "approved_payment_amount_pence": total(approved, "amount_pence"),
    "total_loans": silver["loans"].count(),
    "loan_principal_pence": total(loan_portfolio, "principal_pence"),
    "loan_outstanding_pence": total(
        loan_portfolio, "outstanding_balance_pence"
    ),
    "completed_settlements": settled.count(),
    "settled_gross_pence": total(settled, "gross_amount_pence"),
    "settlement_fees_pence": total(settled, "fee_pence"),
    "settled_net_pence": total(settled, "net_amount_pence"),
    "approved_without_settlement": approved.join(
        silver["settlements"].select("payment_id").distinct(),
        "payment_id",
        "left_anti",
    ).count(),
})

metrics["success_rate_percent"] = round(
    metrics["successful_transactions"]
    * 100 / metrics["total_transactions"],
    2,
)

account_difference = (
    metrics["opening_balance_pence"]
    + metrics["successful_credits_pence"]
    - metrics["successful_debits_pence"]
    - metrics["closing_balance_pence"]
)

settlement_difference = (
    metrics["settled_gross_pence"]
    - metrics["settlement_fees_pence"]
    - metrics["settled_net_pence"]
)

assert account_difference == 0
assert settlement_difference == 0

assert total(daily_kpis, "total_transactions") == 10000

assert total(
    daily_kpis, "gross_attempted_amount_pence"
) == metrics["gross_attempted_amount_pence"]

assert total(
    daily_kpis, "successful_amount_pence"
) == (
    metrics["successful_credits_pence"]
    + metrics["successful_debits_pence"]
)

assert total(branch_performance, "total_accounts") == 2000
assert total(branch_performance, "total_transactions") == 10000

assert total(
    branch_performance, "closing_balance_pence"
) == metrics["closing_balance_pence"]

assert total(loan_portfolio, "loan_count") == 500
assert total(settlement_kpis, "settlement_count") == 4526

banking_overview = spark.createDataFrame([metrics])

print(json.dumps(metrics, indent=2))
print("\nAccount financial difference:", account_difference)
print("Settlement financial difference:", settlement_difference)

print("[PASS] Loan portfolio aggregation")
print("[PASS] Settlement analytics")
print("[PASS] Executive banking KPIs")
print("[PASS] Financial reconciliation")
print("[PASS] Cell 3 completed")

# COMMAND ----------

gold = {
    "daily_transaction_kpis": daily_kpis,
    "account_balances": account_balances,
    "branch_performance": branch_performance,
    "loan_portfolio": loan_portfolio,
    "settlement_kpis": settlement_kpis,
    "banking_overview": banking_overview,
}


def assert_equal(expected, actual):
    assert dict(expected.dtypes) == dict(actual.dtypes)

    actual = actual.select(*expected.columns)

    assert expected.exceptAll(actual).count() == 0
    assert actual.exceptAll(expected).count() == 0


# Validate existing tables before creating anything.
for name, frame in gold.items():
    table_name = f"bankops.gold.{name}"

    if spark.catalog.tableExists(table_name):
        assert_equal(frame, spark.table(table_name))

assert all(
    version(f"bankops.silver.{entity}") == original_version
    for entity, original_version in silver_versions.items()
)

created_tables = 0
reused_tables = 0
gold_counts = {}

for name, frame in gold.items():
    table_name = f"bankops.gold.{name}"

    if spark.catalog.tableExists(table_name):
        reused_tables += 1
        print(f"[REUSED] {table_name}")
    else:
        view = f"gold_{name}_{RUN_ID}"
        frame.createOrReplaceTempView(view)

        spark.sql(f"""
            CREATE TABLE {table_name}
            USING DELTA
            AS SELECT * FROM {view}
        """).collect()

        created_tables += 1
        print(f"[CREATED] {table_name}")

    published = spark.table(table_name)

    assert_equal(frame, published)

    gold_counts[name] = published.count()

assert len(gold_counts) == 6

assert all(
    version(f"bankops.silver.{entity}") == original_version
    for entity, original_version in silver_versions.items()
)

result = {
    "phase": "16.6-16.10",
    "run_id": RUN_ID,
    "silver_entities": len(silver),
    "silver_records": sum(frame.count() for frame in silver.values()),
    "gold_tables": len(gold_counts),
    "created_tables": created_tables,
    "reused_tables": reused_tables,
    "gold_record_counts": gold_counts,
    "banking_metrics": metrics,
    "account_financial_difference_pence": account_difference,
    "settlement_financial_difference_pence": settlement_difference,
    "daily_transaction_reconciliation": "PASS",
    "branch_reconciliation": "PASS",
    "loan_portfolio_reconciliation": "PASS",
    "gold_publication_validation": "PASS",
    "silver_versions": silver_versions,
    "original_silver_versions_unchanged": True,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_16_gold_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - SILVER TO GOLD ANALYTICS")
print("=" * 60)

print(json.dumps(result, indent=2))
print("\nEvidence:", evidence_path)

display(spark.table("bankops.gold.banking_overview"))

print("[PASS] Six Gold tables published")
print("[PASS] Banking KPI generation")
print("[PASS] Account and settlement reconciliation")
print("[PASS] Silver data preserved")
print("[PASS] Phase 16.6-16.10 completed")

# COMMAND ----------
