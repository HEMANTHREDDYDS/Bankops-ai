# Databricks notebook source
import json
import uuid
from datetime import UTC, datetime
from functools import reduce
from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

START = perf_counter()
RUN_ID = uuid.uuid4().hex
CHECKED_AT = datetime.now(UTC).isoformat()

QUALITY_TABLE = "bankops.monitoring.medallion_quality_checks"
FRESHNESS_TABLE = "bankops.monitoring.medallion_source_freshness"
HEALTH_TABLE = "bankops.monitoring.medallion_health_runs"

baseline = json.loads(
    Path(
        "/Volumes/bankops/incidents/evidence/"
        "phase_16_silver_662fc235f03f49ff858b2b9266f02622.json"
    ).read_text()
)

assert baseline["status"] == "PASS"

EXPECTED_COUNTS = baseline["silver_record_counts"]

KEYS = {
    "branches": "branch_id",
    "customers": "customer_id",
    "accounts": "account_id",
    "transactions": "transaction_id",
    "card_payments": "payment_id",
    "loans": "loan_id",
    "settlements": "settlement_id",
    "customer_changes": "event_id",
}


def version(table_name):
    return (
        spark.sql(f"DESCRIBE HISTORY {table_name}")
        .agg(F.max("version"))
        .first()[0]
    )


def snapshot(table_name, table_version):
    return (
        spark.read.option("versionAsOf", table_version)
        .table(table_name)
    )


tables = [
    f"bankops.{layer}.{entity}"
    for layer in ["bronze", "silver"]
    for entity in KEYS
] + [
    "bankops.gold.banking_overview",
    "bankops.gold.account_balances",
]

versions = {
    name: version(name)
    for name in tables
}

bronze = {
    entity: snapshot(
        f"bankops.bronze.{entity}",
        versions[f"bankops.bronze.{entity}"],
    )
    for entity in KEYS
}

silver = {
    entity: snapshot(
        f"bankops.silver.{entity}",
        versions[f"bankops.silver.{entity}"],
    )
    for entity in KEYS
}

checks = []


def record(entity, metric, actual, expected):
    status = "PASS" if actual == expected else "FAIL"

    checks.append((
        RUN_ID,
        entity,
        metric,
        int(actual),
        int(expected),
        status,
        CHECKED_AT,
    ))

    print(f"[{status}] {entity}.{metric}")


print("Monitoring run:", RUN_ID)
print("Monitored Bronze/Silver datasets:", 16)
print("Monitored Gold tables:", 2)
print("[PASS] Verified baseline loaded")
print("[PASS] Cell 1 completed")

# COMMAND ----------

for entity, frame in silver.items():
    key = KEYS[entity]

    silver_count = frame.count()
    bronze_count = bronze[entity].count()

    required = [
        column for column in frame.columns
        if column not in {"before", "after"}
    ]

    missing_condition = reduce(
        lambda left, right: left | right,
        [F.col(column).isNull() for column in required],
    )

    missing = frame.filter(missing_condition).count()

    duplicates = (
        silver_count
        - frame.select(key).distinct().count()
    )

    schema_mismatch = int(
        dict(frame.dtypes) != dict(bronze[entity].dtypes)
    )

    key_difference = (
        bronze[entity].select(key)
        .exceptAll(frame.select(key)).count()
        + frame.select(key)
        .exceptAll(bronze[entity].select(key)).count()
    )

    record(entity, "expected_volume", silver_count, EXPECTED_COUNTS[entity])
    record(entity, "layer_record_count", silver_count, bronze_count)
    record(entity, "missing_required_values", missing, 0)
    record(entity, "duplicate_primary_keys", duplicates, 0)
    record(entity, "schema_mismatch", schema_mismatch, 0)
    record(entity, "key_membership_difference", key_difference, 0)

foreign_keys = [
    ("accounts", "customer_id", "customers"),
    ("accounts", "branch_id", "branches"),
    ("transactions", "account_id", "accounts"),
    ("card_payments", "account_id", "accounts"),
    ("loans", "customer_id", "customers"),
    ("settlements", "payment_id", "card_payments"),
]

for entity, key, parent in foreign_keys:
    orphans = silver[entity].join(
        silver[parent].select(key),
        key,
        "left_anti",
    ).count()

    record(entity, f"orphan_{key}", orphans, 0)

transactions = silver["transactions"]
accounts = silver["accounts"]
loans = silver["loans"]
settlements = silver["settlements"]

record(
    "transactions",
    "invalid_amount_or_timestamp",
    transactions.filter(
        (F.col("amount_pence") <= 0)
        | (F.col("ingestion_timestamp") < F.col("transaction_timestamp"))
    ).count(),
    0,
)

record(
    "loans",
    "invalid_outstanding_balance",
    loans.filter(
        (F.col("outstanding_balance_pence") < 0)
        | (F.col("outstanding_balance_pence") > F.col("principal_pence"))
    ).count(),
    0,
)

record(
    "settlements",
    "invalid_net_amount",
    settlements.filter(
        F.col("net_amount_pence")
        != F.col("gross_amount_pence") - F.col("fee_pence")
    ).count(),
    0,
)


def total(frame, column):
    return int(frame.agg(F.sum(column)).first()[0] or 0)


overview = snapshot(
    "bankops.gold.banking_overview",
    versions["bankops.gold.banking_overview"],
).first().asDict()

gold_accounts = snapshot(
    "bankops.gold.account_balances",
    versions["bankops.gold.account_balances"],
)

successful = transactions.filter(F.col("status") == "SUCCESS")

credits = total(
    successful.filter(F.col("direction") == "CREDIT"),
    "amount_pence",
)

debits = total(
    successful.filter(F.col("direction") == "DEBIT"),
    "amount_pence",
)

expected_closing = (
    total(accounts, "opening_balance_pence") + credits - debits
)

record(
    "transactions", "bronze_silver_amount",
    total(transactions, "amount_pence"),
    total(bronze["transactions"], "amount_pence"),
)

record(
    "gold", "gross_transaction_amount",
    overview["gross_attempted_amount_pence"],
    total(transactions, "amount_pence"),
)

record(
    "gold", "successful_transaction_amount",
    overview["successful_amount_pence"],
    total(successful, "amount_pence"),
)

record(
    "gold", "closing_balance_overview",
    overview["closing_balance_pence"],
    expected_closing,
)

record(
    "gold", "closing_balance_accounts",
    total(gold_accounts, "closing_balance_pence"),
    expected_closing,
)

record(
    "gold", "settled_net_amount",
    overview["settled_net_pence"],
    total(
        settlements.filter(F.col("settlement_status") == "SETTLED"),
        "net_amount_pence",
    ),
)

record(
    "gold", "loan_outstanding",
    overview["loan_outstanding_pence"],
    total(loans, "outstanding_balance_pence"),
)

passed_checks = sum(row[5] == "PASS" for row in checks)
failed_checks = len(checks) - passed_checks

quality_score = round(
    passed_checks * 100 / len(checks), 2
)

print("\nQUALITY SUMMARY")
print("Total checks:", len(checks))
print("Passed checks:", passed_checks)
print("Failed checks:", failed_checks)
print("Quality score:", quality_score)

print("[PASS] Cell 2 completed")

# COMMAND ----------

FRESHNESS_THRESHOLD_MINUTES = 15

FRESHNESS_CONFIG = {
    "transactions": "2026-12-24T23:59:59+00:00",
    "card_payments": "2026-12-24T23:59:59+00:00",
    "customer_changes": "2026-12-31T23:59:59+00:00",
}

freshness_rows = []

for entity, reference in FRESHNESS_CONFIG.items():

    latest = silver[entity].agg(
        F.max("ingestion_timestamp")
    ).first()[0]

    assert latest is not None

    if latest.tzinfo is None:
        latest = latest.replace(tzinfo=UTC)

    reference_time = datetime.fromisoformat(reference)

    age_seconds = int(
        (reference_time - latest).total_seconds()
    )

    if age_seconds < 0:
        status = "FUTURE_EVENT"
    elif age_seconds > FRESHNESS_THRESHOLD_MINUTES * 60:
        status = "STALE"
    else:
        status = "HEALTHY"

    freshness_rows.append((
        RUN_ID,
        entity,
        reference,
        latest.isoformat(),
        age_seconds,
        FRESHNESS_THRESHOLD_MINUTES * 60,
        status,
        CHECKED_AT,
    ))

    print(
        f"[{status}] {entity}: "
        f"{age_seconds / 60:.2f} minutes old"
    )

freshness = spark.createDataFrame(
    freshness_rows,
    """
    run_id STRING,
    entity STRING,
    evaluation_time STRING,
    latest_ingestion STRING,
    age_seconds BIGINT,
    threshold_seconds BIGINT,
    status STRING,
    checked_at STRING
    """,
)

freshness = (
    freshness
    .withColumn("evaluation_time", F.to_timestamp("evaluation_time"))
    .withColumn("latest_ingestion", F.to_timestamp("latest_ingestion"))
    .withColumn("checked_at", F.to_timestamp("checked_at"))
)

freshness_alerts = freshness.filter(
    F.col("status") != "HEALTHY"
).count()

display(freshness)

print("Monitored streaming feeds:", freshness.count())
print("Freshness alerts:", freshness_alerts)
print("[PASS] Freshness monitoring completed")
print("[PASS] Cell 3 completed")

# COMMAND ----------

quality = spark.createDataFrame(
    checks,
    """
    run_id STRING,
    entity STRING,
    metric STRING,
    actual_value BIGINT,
    expected_value BIGINT,
    status STRING,
    checked_at STRING
    """,
).withColumn("checked_at", F.to_timestamp("checked_at"))

health_status = (
    "CRITICAL" if failed_checks > 0
    else "WARNING" if freshness_alerts > 0
    else "HEALTHY"
)

duration = round(perf_counter() - START, 3)

health = spark.createDataFrame([{
    "run_id": RUN_ID,
    "checked_at": CHECKED_AT,
    "total_checks": len(checks),
    "passed_checks": passed_checks,
    "failed_checks": failed_checks,
    "quality_score": quality_score,
    "freshness_alerts": freshness_alerts,
    "health_status": health_status,
    "check_duration_seconds": duration,
}]).withColumn("checked_at", F.to_timestamp("checked_at"))


def persist(frame, table_name, keys):
    view = f"monitor_temp_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table_name}
        USING DELTA
        AS SELECT * FROM {view}
        WHERE 1 = 0
    """).collect()

    assert dict(
        spark.table(table_name).dtypes
    ) == dict(frame.dtypes)

    condition = " AND ".join(
        f"t.{key} = s.{key}" for key in keys
    )

    spark.sql(f"""
        MERGE INTO {table_name} AS t
        USING {view} AS s
        ON {condition}
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

    stored = spark.table(table_name).filter(
        F.col("run_id") == RUN_ID
    ).select(*frame.columns)

    assert stored.exceptAll(frame).count() == 0
    assert frame.exceptAll(stored).count() == 0


persist(quality, QUALITY_TABLE, ["run_id", "entity", "metric"])
persist(freshness, FRESHNESS_TABLE, ["run_id", "entity"])
persist(health, HEALTH_TABLE, ["run_id"])

# Verify monitoring replay does not duplicate metrics.
persist(quality, QUALITY_TABLE, ["run_id", "entity", "metric"])
persist(freshness, FRESHNESS_TABLE, ["run_id", "entity"])
persist(health, HEALTH_TABLE, ["run_id"])

quality_count = spark.table(QUALITY_TABLE).filter(
    F.col("run_id") == RUN_ID
).count()

assert quality_count == len(checks)

assert all(
    version(name) == original_version
    for name, original_version in versions.items()
)

result = {
    "phase": "17.1-17.5",
    "run_id": RUN_ID,
    "monitoring_checks": len(checks),
    "passed_checks": passed_checks,
    "failed_checks": failed_checks,
    "quality_score_percent": quality_score,
    "freshness_feeds_monitored": freshness.count(),
    "freshness_alerts": freshness_alerts,
    "freshness_clock_mode": "SYNTHETIC_REFERENCE_TIME",
    "health_status": health_status,
    "persisted_quality_records": quality_count,
    "monitoring_replay": "PASS",
    "check_duration_seconds": duration,
    "monitored_data_versions_unchanged": True,
    "quality_table": QUALITY_TABLE,
    "freshness_table": FRESHNESS_TABLE,
    "health_table": HEALTH_TABLE,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_17_monitoring_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - PIPELINE HEALTH MONITORING")
print("=" * 60)

print(json.dumps(result, indent=2))
print("\nEvidence:", evidence_path)

display(health)

print("[PASS] Persistent quality monitoring")
print("[PASS] Source freshness monitoring")
print("[PASS] Health status classification")
print("[PASS] Monitoring replay protection")
print("[PASS] Original data tables preserved")
print("[PASS] Phase 17.1-17.5 completed")

# COMMAND ----------
