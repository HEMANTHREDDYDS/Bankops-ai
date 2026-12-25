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
expected_counts = {}

for entry in manifest["files"]:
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

    expected_counts[entity] = entry["record_count"]

PRIMARY_KEYS = {
    "branches": "branch_id",
    "customers": "customer_id",
    "accounts": "account_id",
    "transactions": "transaction_id",
    "card_payments": "payment_id",
    "loans": "loan_id",
    "settlements": "settlement_id",
    "customer_changes": "event_id"
}

FOREIGN_KEYS = [
    ("accounts", "customer_id", "customers", "customer_id"),
    ("accounts", "branch_id", "branches", "branch_id"),
    ("transactions", "account_id", "accounts", "account_id"),
    ("card_payments", "account_id", "accounts", "account_id"),
    ("loans", "customer_id", "customers", "customer_id"),
    ("settlements", "payment_id", "card_payments", "payment_id")
]

assert len(banking_dfs) == 8
assert sum(expected_counts.values()) == 23251

print("Banking entities:", len(banking_dfs))
print("Expected records:", sum(expected_counts.values()))
print("Primary key rules:", len(PRIMARY_KEYS))
print("Foreign key rules:", len(FOREIGN_KEYS))

print("[PASS] Data quality environment initialized")

# COMMAND ----------

BUSINESS_RULES = {
    "customers": {
        "INVALID_CUSTOMER_STATUS":
            ~F.col("status").isin("ACTIVE", "INACTIVE", "SUSPENDED"),

        "INVALID_KYC":
            (F.col("status") == "ACTIVE")
            & (F.col("kyc_status") != "VERIFIED"),

        "INVALID_CUSTOMER_TIMESTAMP":
            F.col("updated_at") < F.col("created_at")
    },

    "accounts": {
        "NEGATIVE_OPENING_BALANCE":
            F.col("opening_balance_pence") < 0,

        "INVALID_ACCOUNT_CURRENCY":
            F.col("currency") != "GBP",

        "INVALID_ACCOUNT_STATUS":
            ~F.col("status").isin("ACTIVE", "FROZEN", "CLOSED")
    },

    "transactions": {
        "INVALID_AMOUNT":
            F.col("amount_pence") <= 0,

        "INVALID_CURRENCY":
            F.col("currency") != "GBP",

        "INVALID_TRANSACTION_STATUS":
            ~F.col("status").isin("SUCCESS", "FAILED", "PENDING"),

        "INVALID_DIRECTION":
            ~F.col("direction").isin("CREDIT", "DEBIT"),

        "INVALID_INGESTION_TIMESTAMP":
            F.col("ingestion_timestamp")
            < F.col("transaction_timestamp"),

        "INVALID_TRANSACTION_DIRECTION":
            (
                F.col("transaction_type").isin("DEPOSIT", "REFUND")
                & (F.col("direction") != "CREDIT")
            ) | (
                F.col("transaction_type").isin("WITHDRAWAL", "PAYMENT")
                & (F.col("direction") != "DEBIT")
            )
    },

    "card_payments": {
        "INVALID_PAYMENT_AMOUNT":
            F.col("amount_pence") <= 0,

        "INVALID_PAYMENT_CURRENCY":
            F.col("currency") != "GBP",

        "INVALID_PAYMENT_TIMESTAMP":
            F.col("ingestion_timestamp") < F.col("payment_timestamp")
    },

    "loans": {
        "INVALID_PRINCIPAL":
            F.col("principal_pence") <= 0,

        "INVALID_OUTSTANDING_BALANCE":
            (F.col("outstanding_balance_pence") < 0)
            | (
                F.col("outstanding_balance_pence")
                > F.col("principal_pence")
            ),

        "CLOSED_LOAN_HAS_BALANCE":
            (F.col("status") == "CLOSED")
            & (F.col("outstanding_balance_pence") != 0)
    },

    "settlements": {
        "INVALID_SETTLEMENT_FEE":
            (F.col("fee_pence") < 0)
            | (F.col("fee_pence") > F.col("gross_amount_pence")),

        "INVALID_NET_AMOUNT":
            ~F.col("net_amount_pence").eqNullSafe(
                F.col("gross_amount_pence") - F.col("fee_pence")
            ),

        "INVALID_SETTLEMENT_CURRENCY":
            F.col("currency") != "GBP"
    },

    "customer_changes": {
        "INVALID_CDC_OPERATION":
            ~F.col("operation").isin("INSERT", "UPDATE", "DELETE"),

        "INVALID_CDC_SEQUENCE":
            F.col("event_sequence") <= 0,

        "INVALID_CDC_STRUCTURE":
            ~(
                (
                    (F.col("operation") == "INSERT")
                    & F.col("before").isNull()
                    & F.col("after").isNotNull()
                ) | (
                    (F.col("operation") == "UPDATE")
                    & F.col("before").isNotNull()
                    & F.col("after").isNotNull()
                ) | (
                    (F.col("operation") == "DELETE")
                    & F.col("before").isNotNull()
                    & F.col("after").isNull()
                )
            )
    }
}


def run_quality_checks(datasets, expected_counts):

    results = []

    def add_result(entity, dimension, rule, violations):
        results.append({
            "entity": entity,
            "dimension": dimension,
            "rule": rule,
            "violations": int(violations),
            "status": "PASS" if violations == 0 else "FAIL"
        })

    for entity, df in datasets.items():

        pk = PRIMARY_KEYS[entity]

        required_fields = [
            column for column in df.columns
            if not (
                entity == "customer_changes"
                and column in ["before", "after"]
            )
        ]

        conditions = {
            f"NULL_{column}": F.col(column).isNull()
            for column in required_fields
        }

        conditions.update(BUSINESS_RULES.get(entity, {}))

        expressions = [
            F.count("*").alias("total_records"),
            F.countDistinct(pk).alias("distinct_keys")
        ]

        expressions.extend([
            F.coalesce(
                F.sum(F.when(condition, 1).otherwise(0)),
                F.lit(0)
            ).alias(rule)
            for rule, condition in conditions.items()
        ])

        metrics = df.agg(*expressions).first().asDict()

        add_result(
            entity, "VOLUME", "EXPECTED_RECORD_COUNT",
            abs(metrics["total_records"] - expected_counts[entity])
        )

        duplicate_excess = (
            metrics["total_records"]
            - metrics[f"NULL_{pk}"]
            - metrics["distinct_keys"]
        )

        add_result(
            entity, "UNIQUENESS", "DUPLICATE_PRIMARY_KEY",
            duplicate_excess
        )

        for rule in conditions:
            dimension = (
                "COMPLETENESS"
                if rule.startswith("NULL_")
                else "BUSINESS_VALIDITY"
            )

            add_result(entity, dimension, rule, metrics[rule])

    # Cross-entity referential integrity
    for child, child_key, parent, parent_key in FOREIGN_KEYS:

        if child not in datasets or parent not in datasets:
            continue

        parent_lookup = datasets[parent].select(
            F.col(parent_key).alias(child_key)
        )

        violations = datasets[child].join(
            parent_lookup,
            child_key,
            "left_anti"
        ).count()

        add_result(
            child,
            "REFERENTIAL_INTEGRITY",
            f"FK_{child_key}_TO_{parent}",
            violations
        )

    passed = sum(r["status"] == "PASS" for r in results)
    failed = len(results) - passed

    return {
        "status": "PASS" if failed == 0 else "FAIL",
        "total_checks": len(results),
        "passed_checks": passed,
        "failed_checks": failed,
        "quality_score": round(
            100 * passed / len(results), 2
        ),
        "results": results
    }


quality_report = run_quality_checks(
    banking_dfs, expected_counts
)

display(
    spark.createDataFrame(quality_report["results"])
    .orderBy("entity", "dimension", "rule")
)

for key, value in quality_report.items():
    if key != "results":
        print(f"{key}: {value}")

assert quality_report["status"] == "PASS"
assert quality_report["quality_score"] == 100.0

print("[PASS] Distributed quality engine validated")

# COMMAND ----------

transactions = banking_dfs["transactions"]
accounts = banking_dfs["accounts"]

sample = transactions.orderBy("transaction_id").limit(1)

sample_id = sample.first()["transaction_id"]

remaining = transactions.filter(
    F.col("transaction_id") != sample_id
)

incidents = {
    "DUPLICATE_PRIMARY_KEY":
        transactions.unionByName(sample),

    "NULL_amount_pence":
        remaining.unionByName(
            sample.withColumn(
                "amount_pence", F.lit(None).cast("long")
            )
        ),

    "INVALID_AMOUNT":
        remaining.unionByName(
            sample.withColumn("amount_pence", F.lit(-100).cast("long"))
        ),

    "INVALID_CURRENCY":
        remaining.unionByName(
            sample.withColumn("currency", F.lit("USD"))
        ),

    "INVALID_TRANSACTION_STATUS":
        remaining.unionByName(
            sample.withColumn("status", F.lit("UNKNOWN"))
        ),

    "FK_account_id_TO_accounts":
        remaining.unionByName(
            sample.withColumn(
                "account_id", F.lit("NON_EXISTENT_ACCOUNT")
            )
        ),

    "INVALID_INGESTION_TIMESTAMP":
        remaining.unionByName(
            sample.withColumn(
                "ingestion_timestamp",
                F.col("transaction_timestamp")
                - F.expr("INTERVAL 1 HOUR")
            )
        ),

    "EXPECTED_RECORD_COUNT":
        remaining
}

incident_results = []

for expected_rule, corrupted_df in incidents.items():

    report = run_quality_checks(
        {
            "transactions": corrupted_df,
            "accounts": accounts
        },
        expected_counts
    )

    detected = any(
        result["entity"] == "transactions"
        and result["rule"] == expected_rule
        and result["status"] == "FAIL"
        for result in report["results"]
    )

    gate_blocked = report["status"] == "FAIL"

    incident_results.append({
        "incident": expected_rule,
        "detected": detected,
        "quality_gate_blocked": gate_blocked,
        "quality_score": report["quality_score"],
        "status": "PASS" if detected and gate_blocked else "FAIL"
    })

    assert detected, f"Incident not detected: {expected_rule}"
    assert gate_blocked, f"Quality gate failed: {expected_rule}"

    print(f"{expected_rule}: DETECTED AND BLOCKED")

display(spark.createDataFrame(incident_results))

assert len(incident_results) == 8
assert all(r["status"] == "PASS" for r in incident_results)

print("[PASS] All controlled quality incidents detected")

# COMMAND ----------

quality_df = spark.createDataFrame(
    quality_report["results"]
)

dimension_summary = (
    quality_df.groupBy("dimension")
    .agg(
        F.count("*").alias("total_checks"),

        F.sum(
            F.when(F.col("status") == "PASS", 1).otherwise(0)
        ).alias("passed_checks"),

        F.sum(
            F.when(F.col("status") == "FAIL", 1).otherwise(0)
        ).alias("failed_checks"),

        F.sum("violations").alias("total_violations")
    )
    .withColumn(
        "quality_score",
        F.round(
            F.col("passed_checks") * 100.0
            / F.col("total_checks"),
            2
        )
    )
)

entity_summary = (
    quality_df.groupBy("entity")
    .agg(
        F.count("*").alias("total_checks"),

        F.sum(
            F.when(F.col("status") == "PASS", 1).otherwise(0)
        ).alias("passed_checks"),

        F.sum("violations").alias("total_violations")
    )
    .withColumn(
        "quality_score",
        F.round(
            F.col("passed_checks") * 100.0
            / F.col("total_checks"),
            2
        )
    )
)

display(dimension_summary.orderBy("dimension"))
display(entity_summary.orderBy("entity"))

# Verify original source integrity
original_metrics = transactions.agg(
    F.count("*").alias("records"),
    F.sum("amount_pence").alias("amount")
).first()

detected_incidents = sum(
    r["detected"] for r in incident_results
)

blocked_incidents = sum(
    r["quality_gate_blocked"] for r in incident_results
)

detection_rate = (
    100 * detected_incidents / len(incident_results)
)

assert original_metrics["records"] == 10000
assert original_metrics["amount"] == 497476727

assert quality_report["failed_checks"] == 0
assert quality_report["quality_score"] == 100.0

assert detected_incidents == 8
assert blocked_incidents == 8

assert len(banking_dfs) == 8

print("=" * 65)
print("BANKOPS AI - DISTRIBUTED DATA QUALITY FRAMEWORK")
print("=" * 65)

print("Banking entities:", len(banking_dfs))
print("Expected source records:", sum(expected_counts.values()))
print("Total quality checks:", quality_report["total_checks"])
print("Passed quality checks:", quality_report["passed_checks"])
print("Failed quality checks:", quality_report["failed_checks"])
print("Data quality score (%):", quality_report["quality_score"])

print("Original quality gate:", quality_report["status"])

print("Injected incidents:", len(incident_results))
print("Detected incidents:", detected_incidents)
print("Blocked corrupted datasets:", blocked_incidents)
print("Controlled detection rate (%):", detection_rate)

print("Original transaction records:", original_metrics["records"])
print("Original transaction amount:", original_metrics["amount"])

print("\nCompleteness validation: PASS")
print("Uniqueness validation: PASS")
print("Business rule validation: PASS")
print("Referential integrity: PASS")
print("Volume reconciliation: PASS")
print("Timestamp validation: PASS")
print("Quality scoring: PASS")
print("Controlled incident detection: PASS")
print("Quality gate decision validation: PASS")
print("Original data integrity: PASS")

print("\n[PASS] Phase 7.13 completed")

# COMMAND ----------

