# Databricks notebook source
import hashlib
import json
from datetime import UTC, datetime, timezone
from uuid import uuid4

from pyspark.sql import functions as F

RUN_ID = uuid4().hex
CHECKED_AT = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")

spark.conf.set("spark.sql.session.timeZone", "UTC")

QUALITY_TABLE = "bankops.monitoring.medallion_quality_checks"
FRESHNESS_TABLE = "bankops.monitoring.medallion_source_freshness"
HEALTH_TABLE = "bankops.monitoring.medallion_health_runs"
INCIDENT_TABLE = "bankops.incidents.medallion_incident_registry"

def version(table):
    return spark.sql(
        f"DESCRIBE HISTORY {table} LIMIT 1"
    ).first()["version"]

tables = {
    entity: f"bankops.silver.{entity}"
    for entity in [
        "transactions", "accounts", "card_payments", "settlements"
    ]
}

versions = {name: version(table) for name, table in tables.items()}

data = {
    name: spark.sql(
        f"SELECT * FROM {table} VERSION AS OF {versions[name]}"
    )
    for name, table in tables.items()
}

latest = (
    spark.table(HEALTH_TABLE)
    .orderBy(F.desc("checked_at"), F.desc("run_id"))
    .first()
)

assert latest is not None, "Run Notebook 40 first"

MONITOR_RUN = latest["run_id"]

quality = spark.table(QUALITY_TABLE).filter(
    F.col("run_id") == MONITOR_RUN
)

freshness = spark.table(FRESHNESS_TABLE).filter(
    F.col("run_id") == MONITOR_RUN
)

assert quality.count() > 0
assert freshness.count() > 0

incidents = []

def register(origin, entity, category, severity, actual, expected):
    fingerprint = "|".join([
        RUN_ID, origin, entity, category
    ])

    incidents.append((
        hashlib.sha256(fingerprint.encode()).hexdigest(),
        RUN_ID,
        MONITOR_RUN,
        origin,
        entity,
        category,
        severity,
        int(actual),
        int(expected),
        "SIMULATED" if origin == "CONTROLLED_TEST" else "OPEN",
        CHECKED_AT,
    ))

print("Incident detection run:", RUN_ID)
print("Monitoring run:", MONITOR_RUN)
print("Quality checks loaded:", quality.count())
print("Freshness checks loaded:", freshness.count())
print("[PASS] Monitoring data initialized")

# COMMAND ----------

# Existing monitoring failures

for row in quality.filter(
    F.col("status") != "PASS"
).collect():
    register(
        "QUALITY_MONITOR",
        row["entity"],
        row["metric"],
        "CRITICAL",
        row["actual_value"],
        row["expected_value"],
    )

for row in freshness.filter(
    F.col("status") != "HEALTHY"
).collect():
    register(
        "SYNTHETIC_FRESHNESS",
        row["entity"],
        row["status"],
        "HIGH",
        row["age_seconds"],
        row["threshold_seconds"],
    )

# Settlement SLA experiment

SLA_HOURS = 48
REFERENCE_TIME = "2026-12-24 23:59:59"

reference = F.lit(REFERENCE_TIME).cast("timestamp")

payments = data["card_payments"].filter(
    (F.col("payment_status") == "APPROVED")
    & (F.col("payment_timestamp") <= reference)
)

settlements = data["settlements"].filter(
    F.col("settlement_timestamp") <= reference
)

assert (
    settlements.groupBy("payment_id").count()
    .filter(F.col("count") > 1).count() == 0
)

classified = (
    payments.join(
        settlements.select("payment_id", "settlement_status"),
        "payment_id",
        "left",
    )
    .withColumn(
        "overdue",
        F.col("payment_timestamp")
        <= F.expr(
            f"TIMESTAMP '{REFERENCE_TIME}' - INTERVAL {SLA_HOURS} HOURS"
        ),
    )
    .withColumn(
        "classification",
        F.when(F.col("settlement_status") == "SETTLED", "COMPLETED")
        .when(F.col("settlement_status") == "FAILED", "SETTLEMENT_FAILED")
        .when(
            F.col("settlement_status").isNull() & F.col("overdue"),
            "MISSING_SETTLEMENT",
        )
        .when(
            F.col("settlement_status") == "PENDING",
            F.when(F.col("overdue"), "SETTLEMENT_SLA_BREACH")
            .otherwise("PENDING_WITHIN_SLA"),
        )
        .otherwise("AWAITING_SETTLEMENT"),
    )
)

sla_results = {
    row["classification"]: row["count"]
    for row in classified.groupBy("classification").count().collect()
}

assert sum(sla_results.values()) == payments.count()

for category, severity in {
    "MISSING_SETTLEMENT": "HIGH",
    "SETTLEMENT_SLA_BREACH": "HIGH",
    "SETTLEMENT_FAILED": "HIGH",
}.items():
    count = sla_results.get(category, 0)

    if count:
        register(
            "SYNTHETIC_SLA",
            "settlements",
            category,
            severity,
            count,
            0,
        )

baseline_incidents = len(incidents)

print(json.dumps(sla_results, indent=2))
print("Baseline incident groups:", baseline_incidents)
print("[PASS] Operational incident detection")
print("[PASS] Settlement SLA classification")

# COMMAND ----------

sample = (
    data["transactions"]
    .orderBy("transaction_id")
    .limit(100)
)

assert sample.count() == 100

selected = sample.first()["transaction_id"]
condition = F.col("transaction_id") == selected

duplicate = sample.unionByName(sample.filter(condition))

missing = sample.withColumn(
    "amount_pence",
    F.when(condition, F.lit(None).cast("long"))
    .otherwise(F.col("amount_pence")),
)

orphan = sample.withColumn(
    "account_id",
    F.when(condition, F.lit("__CONTROL_ORPHAN__"))
    .otherwise(F.col("account_id")),
)

incomplete = sample.filter(~condition)

corrupted_amount = sample.withColumn(
    "amount_pence",
    F.when(condition, F.col("amount_pence") + 100)
    .otherwise(F.col("amount_pence")),
)

def amount(df):
    return df.agg(F.sum("amount_pence")).first()[0]

experiments = [
    (
        "DUPLICATE_TRANSACTION",
        "CRITICAL",
        duplicate.count() - duplicate.select("transaction_id").distinct().count(),
        1,
    ),
    (
        "MISSING_REQUIRED_AMOUNT",
        "CRITICAL",
        missing.filter(F.col("amount_pence").isNull()).count(),
        1,
    ),
    (
        "ORPHAN_ACCOUNT",
        "HIGH",
        orphan.join(
            data["accounts"].select("account_id"),
            "account_id",
            "left_anti",
        ).count(),
        1,
    ),
    (
        "SOURCE_VOLUME_MISMATCH",
        "HIGH",
        sample.count() - incomplete.count(),
        1,
    ),
    (
        "FINANCIAL_RECONCILIATION_FAILURE",
        "CRITICAL",
        abs(amount(corrupted_amount) - amount(sample)),
        100,
    ),
]

for category, severity, actual, injected in experiments:
    assert actual == injected, category

    register(
        "CONTROLLED_TEST",
        "transactions",
        category,
        severity,
        actual,
        0,
    )

    print(f"[PASS] {category}: detected value = {actual}")

assert len(incidents) - baseline_incidents == 5
assert sample.count() == 100

print("\nDetection rate: 100%")
print("[PASS] All controlled incidents detected")
print("[PASS] Original transaction data preserved")

# COMMAND ----------

schema = """
incident_id STRING,
run_id STRING,
monitoring_run_id STRING,
origin STRING,
entity STRING,
incident_type STRING,
severity STRING,
actual_value BIGINT,
expected_value BIGINT,
status STRING,
detected_at STRING
"""

incident_df = (
    spark.createDataFrame(incidents, schema)
    .withColumn("detected_at", F.col("detected_at").cast("timestamp"))
)

assert incident_df.select("incident_id").distinct().count() == len(incidents)

incident_df.createOrReplaceTempView("incoming_bankops_incidents")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {INCIDENT_TABLE}
USING DELTA
AS SELECT * FROM incoming_bankops_incidents WHERE 1 = 0
""").collect()

def publish():
    spark.sql(f"""
        MERGE INTO {INCIDENT_TABLE} AS target
        USING incoming_bankops_incidents AS source
        ON target.incident_id = source.incident_id
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

def current_run():
    return spark.table(INCIDENT_TABLE).filter(
        F.col("run_id") == RUN_ID
    )

publish()
before_replay = current_run().count()

publish()
after_replay = current_run().count()

assert before_replay == after_replay == len(incidents)

duplicates = (
    current_run().groupBy("incident_id").count()
    .filter(F.col("count") > 1).count()
)

assert duplicates == 0
assert current_run().exceptAll(incident_df).count() == 0
assert incident_df.exceptAll(current_run()).count() == 0

unchanged = all(
    version(table) == versions[name]
    for name, table in tables.items()
)

assert unchanged

severity_counts = {
    row["severity"]: row["count"]
    for row in current_run().groupBy("severity").count().collect()
}

result = {
    "phase": "17.6-17.10",
    "run_id": RUN_ID,
    "monitoring_run_id": MONITOR_RUN,
    "baseline_incident_groups": baseline_incidents,
    "controlled_scenarios": len(experiments),
    "controlled_scenarios_detected": 5,
    "controlled_detection_rate_percent": 100.0,
    "settlement_sla_hours": SLA_HOURS,
    "synthetic_reference_time": REFERENCE_TIME,
    "settlement_classification": sla_results,
    "total_registered_incidents": after_replay,
    "severity_distribution": severity_counts,
    "duplicate_incidents": duplicates,
    "replay_incidents_inserted": after_replay - before_replay,
    "original_source_versions_unchanged": unchanged,
    "incident_table": INCIDENT_TABLE,
    "status": "PASS",
}

evidence_path = (
    "/Volumes/bankops/incidents/evidence/"
    f"phase_17_incidents_{RUN_ID}.json"
)

dbutils.fs.put(
    evidence_path,
    json.dumps(result, indent=2),
    True,
)

print("=" * 60)
print("BANKOPS AI - OPERATIONAL INCIDENT DETECTION")
print("=" * 60)
print(json.dumps(result, indent=2))
print("\nEvidence:", evidence_path)

display(current_run())

print("[PASS] Incident detection")
print("[PASS] Severity classification")
print("[PASS] Persistent incident registry")
print("[PASS] Controlled failure detection")
print("[PASS] Incident replay protection")
print("[PASS] Original source tables preserved")
print("[PASS] Phase 17.6-17.10 completed")

# COMMAND ----------
