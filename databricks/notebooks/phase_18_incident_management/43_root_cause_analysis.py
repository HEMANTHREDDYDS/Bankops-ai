# Databricks notebook source
import hashlib
import json
from collections import Counter
from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.window import Window

RUN_ID = uuid4().hex

REGISTRY = "bankops.incidents.medallion_incident_registry"
LIFECYCLE = "bankops.incidents.incident_lifecycle_events"
TARGET = "bankops.incidents.root_cause_analysis"

sources = [
    REGISTRY,
    LIFECYCLE,
    "bankops.silver.card_payments",
    "bankops.silver.settlements",
]

def version(table):
    return spark.sql(
        f"DESCRIBE HISTORY {table} LIMIT 1"
    ).first()["version"]

versions = {table: version(table) for table in sources}

def snapshot(table):
    return spark.sql(
        f"SELECT * FROM {table} VERSION AS OF {versions[table]}"
    )

ledger = snapshot(LIFECYCLE)

latest = ledger.orderBy(
    F.desc("event_timestamp"), F.desc("run_id")
).first()

assert latest is not None

LIFECYCLE_RUN = latest["run_id"]

window = Window.partitionBy("incident_id").orderBy(
    F.desc("event_sequence")
)

current = (
    ledger.filter(F.col("run_id") == LIFECYCLE_RUN)
    .withColumn("rank", F.row_number().over(window))
    .filter(F.col("rank") == 1)
    .select("incident_id", "new_status")
)

investigations = snapshot(REGISTRY).join(
    current, "incident_id", "inner"
).collect()

assert len(investigations) == current.count()
assert len({row["run_id"] for row in investigations}) == 1

DETECTION_RUN = investigations[0]["run_id"]

evidence = json.loads(dbutils.fs.head(
    f"/Volumes/bankops/incidents/evidence/phase_17_incidents_{DETECTION_RUN}.json",
    1000000,
))

assert evidence["status"] == "PASS"

print("Investigation run:", RUN_ID)
print("Lifecycle run:", LIFECYCLE_RUN)
print("Incidents loaded:", len(investigations))
print("[PASS] Investigation context initialized")

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")

REFERENCE = datetime.fromisoformat(
    evidence["synthetic_reference_time"]
).strftime("%Y-%m-%d %H:%M:%S")

SLA_HOURS = int(evidence["settlement_sla_hours"])

reference = F.lit(REFERENCE).cast("timestamp")

payments = snapshot("bankops.silver.card_payments").filter(
    (F.col("payment_status") == "APPROVED")
    & (F.col("payment_timestamp") <= reference)
)

settlements = snapshot("bankops.silver.settlements").filter(
    F.col("settlement_timestamp") <= reference
)

assert (
    settlements.groupBy("payment_id").count()
    .filter(F.col("count") > 1).count() == 0
)

classified = (
    payments.join(
        settlements.select("payment_id", "settlement_status"),
        "payment_id", "left",
    )
    .withColumn(
        "overdue",
        F.col("payment_timestamp") <= F.expr(
            f"TIMESTAMP '{REFERENCE}' - INTERVAL {SLA_HOURS} HOURS"
        ),
    )
    .withColumn(
        "category",
        F.when(F.col("settlement_status") == "FAILED", "SETTLEMENT_FAILED")
        .when(
            F.col("settlement_status").isNull() & F.col("overdue"),
            "MISSING_SETTLEMENT",
        )
        .when(
            (F.col("settlement_status") == "PENDING") & F.col("overdue"),
            "SETTLEMENT_SLA_BREACH",
        )
        .otherwise("NO_SELECTED_INCIDENT"),
    )
)

impact = {
    row["category"]: {
        "records": row["records"],
        "amount_pence": row["amount_pence"],
    }
    for row in classified.filter(
        F.col("category") != "NO_SELECTED_INCIDENT"
    ).groupBy("category").agg(
        F.count("*").alias("records"),
        F.sum("amount_pence").alias("amount_pence"),
    ).collect()
}

for row in investigations:
    if row["origin"] == "SYNTHETIC_SLA":
        measured = impact[row["incident_type"]]
        assert measured["records"] == row["actual_value"]

print(json.dumps(impact, indent=2))

print("[PASS] Settlement incident counts reconciled")
print("[PASS] Financial exposure calculated")

# COMMAND ----------

RULES = {
    "DUPLICATE_TRANSACTION": (
        "Duplicate transaction deliberately injected",
        "Verify payload identity before deduplication",
    ),
    "MISSING_REQUIRED_AMOUNT": (
        "Required amount deliberately removed",
        "Quarantine invalid payload and request correction",
    ),
    "ORPHAN_ACCOUNT": (
        "Invalid account reference deliberately injected",
        "Validate account reference before replay",
    ),
    "SOURCE_VOLUME_MISMATCH": (
        "Source record deliberately removed",
        "Reconcile manifest and recover missing records",
    ),
    "FINANCIAL_RECONCILIATION_FAILURE": (
        "Transaction amount deliberately altered",
        "Reconcile monetary values against trusted source",
    ),
    "MISSING_SETTLEMENT": (
        "Approved payment has no settlement within SLA",
        "Check settlement ingestion and payment reconciliation",
    ),
    "SETTLEMENT_SLA_BREACH": (
        "Pending settlement exceeded experimental SLA",
        "Investigate settlement processing backlog",
    ),
    "SETTLEMENT_FAILED": (
        "Settlement recorded a failed status",
        "Inspect failure reason before authorized retry",
    ),
    "STALE": (
        "Source freshness threshold breached",
        "Inspect upstream delivery and ingestion timestamps",
    ),
    "FUTURE_EVENT": (
        "Source timestamp exceeds evaluation clock",
        "Validate timezone and event timestamp",
    ),
}

analysis_rows = []

for row in investigations:
    incident_id = row["incident_id"]
    category = row["incident_type"]
    origin = row["origin"]

    hypothesis, action = RULES.get(
        category,
        (
            "Root cause not yet established",
            "Perform manual investigation of monitoring evidence",
        ),
    )

    affected = None
    exposure = None
    unit = "CHECK_VALUE"
    evidence_type = "HYPOTHESIS"

    if origin == "CONTROLLED_TEST":
        evidence_type = "KNOWN_TEST_INJECTION"
        group = "CONTROLLED_TRANSACTION_QUALITY"

        if category == "FINANCIAL_RECONCILIATION_FAILURE":
            unit = "PENCE"
        else:
            affected = row["actual_value"]
            unit = "RECORDS"

    elif origin == "SYNTHETIC_SLA":
        group = "SETTLEMENT_OPERATIONS"
        affected = impact[category]["records"]
        exposure = impact[category]["amount_pence"]
        unit = "RECORDS"

    elif origin == "SYNTHETIC_FRESHNESS":
        group = "SOURCE_FRESHNESS"
        unit = "SECONDS"

    else:
        group = "DATA_QUALITY_MONITORING"

    analysis_rows.append((
        hashlib.sha256(
            f"{RUN_ID}|{incident_id}".encode()
        ).hexdigest(),
        RUN_ID,
        incident_id,
        category,
        origin,
        row["severity"],
        row["new_status"],
        hypothesis,
        action,
        evidence_type,
        group,
        row["actual_value"],
        unit,
        affected,
        exposure,
        "RECOMMENDATION_ONLY",
    ))

schema = """
analysis_id STRING,
run_id STRING,
incident_id STRING,
incident_type STRING,
origin STRING,
severity STRING,
incident_status STRING,
root_cause_hypothesis STRING,
recommended_action STRING,
evidence_type STRING,
correlation_group STRING,
observed_value BIGINT,
metric_unit STRING,
affected_records BIGINT,
gross_exposure_pence BIGINT,
execution_policy STRING
"""

analysis_df = spark.createDataFrame(analysis_rows, schema)

assert analysis_df.count() == len(investigations)

assert (
    analysis_df.select("incident_id").distinct().count()
    == len(investigations)
)

assert analysis_df.filter(
    F.col("evidence_type") == "KNOWN_TEST_INJECTION"
).count() == 5

display(analysis_df.select(
    "incident_type",
    "severity",
    "root_cause_hypothesis",
    "evidence_type",
    "recommended_action",
))

display(
    analysis_df.groupBy("correlation_group").count()
)

print("[PASS] Root cause rule evaluation")
print("[PASS] Recovery recommendations generated")
print("[PASS] Candidate incident correlation")

# COMMAND ----------

analysis_df.createOrReplaceTempView("incoming_root_cause_analysis")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
USING DELTA
AS SELECT * FROM incoming_root_cause_analysis WHERE 1 = 0
""").collect()

def publish():
    spark.sql(f"""
        MERGE INTO {TARGET} AS target
        USING incoming_root_cause_analysis AS source
        ON target.analysis_id = source.analysis_id
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

def saved():
    return spark.table(TARGET).filter(F.col("run_id") == RUN_ID)

publish()
before = saved().count()

publish()
after = saved().count()

assert before == after == len(investigations)

assert saved().exceptAll(analysis_df).count() == 0
assert analysis_df.exceptAll(saved()).count() == 0

duplicates = (
    saved().groupBy("analysis_id").count()
    .filter(F.col("count") > 1).count()
)

assert duplicates == 0

unchanged = all(
    version(table) == versions[table]
    for table in sources
)

assert unchanged

groups = {
    row["correlation_group"]: row["count"]
    for row in saved().groupBy("correlation_group").count().collect()
}

known = saved().filter(
    F.col("evidence_type") == "KNOWN_TEST_INJECTION"
).count()

result = {
    "phase": "18.6-18.10",
    "run_id": RUN_ID,
    "lifecycle_run_id": LIFECYCLE_RUN,
    "detection_run_id": DETECTION_RUN,
    "analyzed_incidents": after,
    "known_controlled_causes": known,
    "operational_hypotheses": after - known,
    "settlement_affected_payments": sum(
        value["records"] for value in impact.values()
    ),
    "settlement_gross_exposure_pence": sum(
        value["amount_pence"] for value in impact.values()
    ),
    "correlation_groups": groups,
    "recovery_recommendations": after,
    "duplicate_analysis_records": duplicates,
    "replay_records_inserted": after - before,
    "original_source_versions_unchanged": unchanged,
    "autonomous_recovery_executed": False,
    "analysis_table": TARGET,
    "status": "PASS",
}

path = (
    "/Volumes/bankops/incidents/evidence/"
    f"phase_18_rca_{RUN_ID}.json"
)

dbutils.fs.put(path, json.dumps(result, indent=2), True)

print("=" * 60)
print("BANKOPS AI - ROOT CAUSE ANALYSIS")
print("=" * 60)
print(json.dumps(result, indent=2))
print("\nEvidence:", path)

print("[PASS] Incident investigation")
print("[PASS] Financial impact assessment")
print("[PASS] Root cause hypotheses")
print("[PASS] Candidate incident correlation")
print("[PASS] Recovery recommendations")
print("[PASS] Persistent investigation results")
print("[PASS] Replay protection")
print("[PASS] Original tables preserved")
print("[PASS] Phase 18.6-18.10 completed")

# COMMAND ----------
