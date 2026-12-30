# Databricks notebook source
import json
from uuid import uuid4

from pyspark.sql import functions as F

dbutils.widgets.text("stage", "bronze_check")
dbutils.widgets.text("workflow_run_id", "")
dbutils.widgets.text("inject_failure", "false")

STAGE = dbutils.widgets.get("stage")

RUN_ID = (
    dbutils.widgets.get("workflow_run_id")
    or f"manual_{uuid4().hex}"
)

INJECT_FAILURE = (
    dbutils.widgets.get("inject_failure").lower() == "true"
)

AUDIT = "bankops.monitoring.workflow_task_audit"

EXPECTED = {
    "branches": 20,
    "customers": 1000,
    "accounts": 2000,
    "transactions": 10000,
    "card_payments": 5000,
    "loans": 500,
    "settlements": 4526,
    "customer_changes": 205,
}

EXPECTED_GOLD = {
    "daily_transaction_kpis": 365,
    "account_balances": 2000,
    "branch_performance": 20,
    "loan_portfolio": 11,
    "settlement_kpis": 3,
    "banking_overview": 1,
}

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT} (
    workflow_run_id STRING,
    stage STRING,
    status STRING,
    details STRING,
    checked_at TIMESTAMP
)
USING DELTA
""").collect()

print("Workflow run:", RUN_ID)
print("Stage:", STAGE)
print("Controlled failure:", INJECT_FAILURE)

# COMMAND ----------

def counts(layer, entities):
    query = " UNION ALL ".join(
        f"SELECT '{name}' AS entity, COUNT(*) AS records "
        f"FROM bankops.{layer}.{name}"
        for name in entities
    )

    return {
        row["entity"]: row["records"]
        for row in spark.sql(query).collect()
    }


def bronze_check():
    actual = counts("bronze", EXPECTED)

    assert actual == EXPECTED, "Bronze record count mismatch"

    return {
        "entities": len(actual),
        "total_records": sum(actual.values()),
    }


def silver_check():
    actual = counts("silver", EXPECTED)

    assert actual == EXPECTED
    assert actual == counts("bronze", EXPECTED)

    metrics = spark.sql("""
        SELECT
            COUNT(*) AS records,
            COUNT(DISTINCT transaction_id) AS unique_records,
            SUM(amount_pence) AS amount_pence,
            COUNT_IF(
                amount_pence IS NULL OR amount_pence <= 0
            ) AS invalid_records
        FROM bankops.silver.transactions
    """).first().asDict()

    bronze_amount = spark.sql("""
        SELECT SUM(amount_pence) AS amount
        FROM bankops.bronze.transactions
    """).first()["amount"]

    assert metrics["records"] == metrics["unique_records"]
    assert metrics["invalid_records"] == 0
    assert metrics["amount_pence"] == bronze_amount

    if INJECT_FAILURE:
        raise RuntimeError("CONTROLLED_WORKFLOW_FAILURE")

    return {
        "total_records": sum(actual.values()),
        "financial_difference_pence": 0,
        **metrics,
    }


def gold_check():
    actual = counts("gold", EXPECTED_GOLD)

    assert actual == EXPECTED_GOLD

    overview = spark.table(
        "bankops.gold.banking_overview"
    ).first().asDict()

    transactions = spark.sql("""
        SELECT COUNT(*) AS records, SUM(amount_pence) AS amount
        FROM bankops.silver.transactions
    """).first()

    assert overview["total_transactions"] == transactions["records"]
    assert overview["gross_attempted_amount_pence"] == transactions["amount"]

    assert overview["closing_balance_pence"] == (
        overview["opening_balance_pence"]
        + overview["successful_credits_pence"]
        - overview["successful_debits_pence"]
    )

    return {
        "gold_tables": len(actual),
        "gold_records": sum(actual.values()),
        "financial_difference_pence": 0,
    }


print("[PASS] Workflow validation functions initialized")

# COMMAND ----------

def audit(status, details):
    result = spark.createDataFrame(
        [(RUN_ID, STAGE, status, json.dumps(details))],
        """
        workflow_run_id STRING,
        stage STRING,
        status STRING,
        details STRING
        """,
    ).withColumn("checked_at", F.current_timestamp())

    result.createOrReplaceTempView("incoming_workflow_audit")

    spark.sql(f"""
        MERGE INTO {AUDIT} AS target
        USING incoming_workflow_audit AS source
        ON target.workflow_run_id = source.workflow_run_id
        AND target.stage = source.stage
        WHEN MATCHED THEN UPDATE SET
            target.status = source.status,
            target.details = source.details,
            target.checked_at = source.checked_at
        WHEN NOT MATCHED THEN INSERT *
    """).collect()


def finalize():
    rows = spark.table(AUDIT).filter(
        F.col("workflow_run_id") == RUN_ID
    ).collect()

    statuses = {
        row["stage"]: row["status"]
        for row in rows
    }

    expected = [
        "bronze_check",
        "silver_check",
        "gold_check",
    ]

    passed = sum(
        statuses.get(stage) == "PASS"
        for stage in expected
    )

    return {
        "expected_validation_tasks": len(expected),
        "passed_validation_tasks": passed,
        "task_statuses": {
            stage: statuses.get(stage, "NOT_EXECUTED")
            for stage in expected
        },
        "workflow_status": "PASS" if passed == 3 else "FAIL",
    }


print("[PASS] Persistent workflow monitoring initialized")

# COMMAND ----------

handlers = {
    "bronze_check": bronze_check,
    "silver_check": silver_check,
    "gold_check": gold_check,
    "finalize": finalize,
}

assert STAGE in handlers, f"Unknown workflow stage: {STAGE}"

try:
    result = handlers[STAGE]()
except Exception as error:
    audit("FAIL", {"error": str(error)})
    raise

status = result.get("workflow_status", "PASS")

audit(status, result)

output = {
    "workflow_run_id": RUN_ID,
    "stage": STAGE,
    "status": status,
    **result,
}

print(json.dumps(output, indent=2))

if status != "PASS":
    raise RuntimeError("Workflow validation failed")

print(f"[PASS] {STAGE} completed")

# COMMAND ----------
