# Databricks notebook source
import json
import uuid
from pathlib import Path

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex

PREVIOUS_TABLE = (
    "bankops.incidents.customer_cdc_state_"
    "8c6f00904ee8458d8df93eed08ab3c19"
)

TARGET_TABLE = f"bankops.incidents.cdc_recovery_{RUN_ID}"
AUDIT_TABLE = f"bankops.monitoring.cdc_audit_{RUN_ID}"
QUARANTINE_TABLE = f"bankops.quarantine.cdc_rejected_{RUN_ID}"


def version(table_name):
    return (
        spark.sql(f"DESCRIBE HISTORY {table_name}")
        .agg(F.max("version"))
        .first()[0]
    )


def create_table(frame, table_name):
    view = f"cdc_temp_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)

    spark.sql(f"""
        CREATE TABLE {table_name}
        USING DELTA
        AS SELECT * FROM {view}
    """).collect()


BASELINE_VERSION = version(PREVIOUS_TABLE)

BRONZE_VERSIONS = {
    name: version(name)
    for name in [
        "bankops.bronze.customers",
        "bankops.bronze.customer_changes",
    ]
}

baseline = (
    spark.read.option("versionAsOf", BASELINE_VERSION)
    .table(PREVIOUS_TABLE)
)

create_table(baseline, TARGET_TABLE)

selected = (
    baseline.filter(~F.col("is_deleted"))
    .select("customer_id", "last_event_sequence")
    .orderBy("customer_id")
    .limit(2)
    .collect()
)

A = selected[0]["customer_id"]
B = selected[1]["customer_id"]

SEQ_A = selected[0]["last_event_sequence"]
SEQ_B = selected[1]["last_event_sequence"]

payload = F.col("payload")
null_payload = F.lit(None).cast(
    baseline.schema["payload"].dataType
)


def change_risk(column, timestamp):
    return (
        column.withField(
            "risk_rating",
            F.when(column["risk_rating"] == "LOW", "MEDIUM")
            .when(column["risk_rating"] == "MEDIUM", "HIGH")
            .otherwise("LOW"),
        )
        .withField("updated_at", F.to_timestamp(F.lit(timestamp)))
    )


a1 = change_risk(payload, "2027-01-01 00:00:01")
a2 = change_risk(a1, "2027-01-01 00:00:02")
a3 = change_risk(a2, "2027-01-01 00:00:03")


def make_event(key, label, seq, previous, operation, before, after):
    return baseline.filter(F.col("customer_id") == key).select(
        F.lit(f"TEST_{RUN_ID}_{label}").alias("event_id"),
        "customer_id",
        F.lit(operation).alias("operation"),
        F.lit(seq).cast("bigint").alias("event_sequence"),
        F.lit(previous).cast("bigint").alias("previous_sequence"),
        before.alias("before"),
        after.alias("after"),
    )


first = make_event(A, "FIRST", 206, SEQ_A, "UPDATE", payload, a1)

future = make_event(A, "FUTURE", 207, 206, "UPDATE", a1, a2)

delete = make_event(
    B, "DELETE", 208, SEQ_B, "DELETE", payload, null_payload
)

stale = make_event(
    B, "STALE", 1, 0, "INSERT", null_payload, payload
)

invalid_before = make_event(
    A, "CORRECTION", 209, 207, "UPDATE", payload, a3
)

corrected = make_event(
    A, "CORRECTION", 209, 207, "UPDATE", a2, a3
)

conflict = first.withColumn(
    "after",
    change_risk(F.col("after"), "2027-01-01 00:00:04"),
)

print("Initial active customers:",
      baseline.filter(~F.col("is_deleted")).count())

print("[PASS] Isolated recovery target created")
print("[PASS] Controlled failure scenarios prepared")
print("[PASS] Cell 1 completed")

# COMMAND ----------

def fingerprint(frame):
    return frame.withColumn(
        "fingerprint",
        F.sha2(
            F.to_json(
                F.struct(*frame.columns),
                {
                    "ignoreNullFields": "false",
                    "timeZone": "UTC",
                    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
                },
            ),
            256,
        ),
    )


audit_schema = (
    fingerprint(first)
    .withColumn("attempt", F.lit(0))
    .withColumn("decision", F.lit(""))
    .limit(0)
)

create_table(audit_schema, AUDIT_TABLE)


def process_event(frame, attempt, expected_decision):
    event = fingerprint(frame)

    metadata = event.select(
        "event_id",
        "event_sequence",
        "previous_sequence",
        "operation",
        "fingerprint",
    ).first()

    existing = (
        spark.table(AUDIT_TABLE)
        .filter(
            (F.col("event_id") == metadata["event_id"])
            & (F.col("decision") == "APPLIED")
        )
        .select("fingerprint")
        .first()
    )

    current = (
        event.alias("e")
        .join(
            spark.table(TARGET_TABLE).alias("t"),
            F.col("e.customer_id") == F.col("t.customer_id"),
            "left",
        )
        .select(
            F.col("t.last_event_sequence").alias("sequence"),
            F.col("t.is_deleted").alias("deleted"),
            F.col("e.before").eqNullSafe(
                F.col("t.payload")
            ).alias("before_matches"),
            F.col("e.after").isNull().alias("after_null"),
            F.col("e.before").isNull().alias("before_null"),
            F.col("e.after.customer_id").eqNullSafe(
                F.col("e.customer_id")
            ).alias("after_matches_id"),
        )
        .first()
    )

    sequence = current["sequence"] or 0
    operation = metadata["operation"]

    valid_transition = (
        (
            operation == "UPDATE"
            and current["deleted"] is False
            and current["before_matches"]
            and current["after_matches_id"]
        )
        or (
            operation == "DELETE"
            and current["deleted"] is False
            and current["before_matches"]
            and current["after_null"]
        )
        or (
            operation == "INSERT"
            and (
                current["sequence"] is None
                or current["deleted"] is True
            )
            and current["before_null"]
            and current["after_matches_id"]
        )
    )

    if existing is not None:
        decision = (
            "DUPLICATE_EVENT"
            if existing["fingerprint"] == metadata["fingerprint"]
            else "EVENT_ID_CONFLICT"
        )
    elif metadata["event_sequence"] <= sequence:
        decision = "STALE_SEQUENCE"
    elif metadata["previous_sequence"] > sequence:
        decision = "MISSING_PREDECESSOR"
    elif metadata["previous_sequence"] != sequence:
        decision = "INVALID_PREDECESSOR"
    elif not valid_transition:
        decision = "INVALID_TRANSITION"
    else:
        decision = "APPLIED"

    assert decision == expected_decision, (
        f"Expected {expected_decision}, got {decision}"
    )

    previous_version = version(TARGET_TABLE)

    if decision == "APPLIED":
        view = f"cdc_apply_{RUN_ID}"
        event.createOrReplaceTempView(view)

        spark.sql(f"""
            MERGE INTO {TARGET_TABLE} AS t
            USING {view} AS s
            ON t.customer_id = s.customer_id

            WHEN MATCHED
             AND s.event_sequence > t.last_event_sequence
            THEN UPDATE SET
                t.payload = s.`after`,
                t.last_event_sequence = s.event_sequence,
                t.last_event_id = s.event_id,
                t.is_deleted = (s.operation = 'DELETE')

            WHEN NOT MATCHED
             AND s.operation = 'INSERT'
            THEN INSERT (
                customer_id, payload, last_event_sequence,
                last_event_id, is_deleted
            )
            VALUES (
                s.customer_id, s.`after`, s.event_sequence,
                s.event_id, FALSE
            )
        """).collect()

    else:
        assert version(TARGET_TABLE) == previous_version

    (
        event.withColumn("attempt", F.lit(attempt))
        .withColumn("decision", F.lit(decision))
        .write.format("delta")
        .mode("append")
        .saveAsTable(AUDIT_TABLE)
    )

    print(f"[PASS] Attempt {attempt}: {decision}")


print("[PASS] Event fingerprinting initialized")
print("[PASS] CDC sequence protection initialized")
print("[PASS] Persistent audit framework initialized")
print("[PASS] Cell 2 completed")

# COMMAND ----------

# Future update arrives before its predecessor.
process_event(future, 1, "MISSING_PREDECESSOR")

# Apply the missing predecessor.
process_event(first, 2, "APPLIED")

# Recover the previously blocked update.
process_event(future, 3, "APPLIED")

# Replay an identical event.
process_event(first, 4, "DUPLICATE_EVENT")

# Same event ID, different payload.
process_event(conflict, 5, "EVENT_ID_CONFLICT")

# Delete another customer.
process_event(delete, 6, "APPLIED")

# Attempt to resurrect the deleted customer using a stale event.
process_event(stale, 7, "STALE_SEQUENCE")

# Submit an update containing an incorrect before snapshot.
process_event(invalid_before, 8, "INVALID_TRANSITION")

# Recover using the correct before snapshot.
process_event(corrected, 9, "APPLIED")

audit = spark.table(AUDIT_TABLE)

decisions = {
    row["decision"]: row["count"]
    for row in audit.groupBy("decision").count().collect()
}

assert decisions == {
    "APPLIED": 4,
    "MISSING_PREDECESSOR": 1,
    "DUPLICATE_EVENT": 1,
    "EVENT_ID_CONFLICT": 1,
    "STALE_SEQUENCE": 1,
    "INVALID_TRANSITION": 1,
}

rejected = audit.filter(
    ~F.col("decision").isin("APPLIED", "DUPLICATE_EVENT")
)

create_table(rejected, QUARANTINE_TABLE)

assert spark.table(QUARANTINE_TABLE).count() == 4

display(
    audit.select(
        "attempt",
        "operation",
        "event_sequence",
        "previous_sequence",
        "decision",
    ).orderBy("attempt")
)

print("Total event attempts:", audit.count())
print("Applied events:", decisions["APPLIED"])
print("Duplicate events skipped:", 1)
print("Rejected attempts:", 4)

print("[PASS] Out-of-order event recovery")
print("[PASS] Conflicting payload detection")
print("[PASS] Deletion tombstone protection")
print("[PASS] Invalid snapshot recovery")
print("[PASS] Cell 3 completed")

# COMMAND ----------

target = spark.table(TARGET_TABLE)
audit = spark.table(AUDIT_TABLE)
quarantine = spark.table(QUARANTINE_TABLE)


def expected_state(event):
    return event.select(
        "customer_id",
        F.col("after").alias("payload"),
        F.col("event_sequence").alias("last_event_sequence"),
        F.col("event_id").alias("last_event_id"),
        (F.col("operation") == "DELETE").alias("is_deleted"),
    )


expected = (
    baseline.filter(~F.col("customer_id").isin(A, B))
    .unionByName(expected_state(corrected))
    .unionByName(expected_state(delete))
)

missing = expected.exceptAll(target).count()
unexpected = target.exceptAll(expected).count()

duplicates = (
    target.count()
    - target.select("customer_id").distinct().count()
)

recovered_events = (
    quarantine.alias("q")
    .join(
        audit.filter(F.col("decision") == "APPLIED").alias("a"),
        (F.col("q.event_id") == F.col("a.event_id"))
        & (F.col("a.attempt") > F.col("q.attempt")),
        "inner",
    )
    .select(F.col("q.event_id"))
    .distinct()
    .count()
)

active_customers = target.filter(
    ~F.col("is_deleted")
).count()

tombstones = target.filter(
    F.col("is_deleted")
).count()

assert active_customers == 1025
assert tombstones == 25
assert recovered_events == 2
assert missing == unexpected == duplicates == 0

assert version(PREVIOUS_TABLE) == BASELINE_VERSION

assert all(
    version(name) == original_version
    for name, original_version in BRONZE_VERSIONS.items()
)

assert target.filter(
    (F.col("customer_id") == B)
    & F.col("is_deleted")
    & (F.col("last_event_sequence") == 208)
).count() == 1

result = {
    "phase": "14.6-14.10",
    "run_id": RUN_ID,
    "total_event_attempts": audit.count(),
    "applied_events": decisions["APPLIED"],
    "duplicate_events_skipped": decisions["DUPLICATE_EVENT"],
    "out_of_order_events_detected": decisions["MISSING_PREDECESSOR"],
    "conflicting_events_blocked": decisions["EVENT_ID_CONFLICT"],
    "stale_events_blocked": decisions["STALE_SEQUENCE"],
    "invalid_transitions_blocked": decisions["INVALID_TRANSITION"],
    "quarantined_attempts": quarantine.count(),
    "recovered_events": recovered_events,
    "current_customers": active_customers,
    "deletion_tombstones": tombstones,
    "duplicate_primary_keys": duplicates,
    "missing_records": missing,
    "unexpected_records": unexpected,
    "stale_resurrection_blocked": True,
    "previous_cdc_state_unchanged": True,
    "original_bronze_versions_unchanged": True,
    "target_table": TARGET_TABLE,
    "audit_table": AUDIT_TABLE,
    "quarantine_table": QUARANTINE_TABLE,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_14_cdc_recovery_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - CDC FAILURE PROTECTION AND RECOVERY")
print("=" * 60)

print(json.dumps(result, indent=2))
print("\nEvidence:", evidence_path)

print("[PASS] Out-of-order event protection")
print("[PASS] Duplicate and conflicting event detection")
print("[PASS] Stale deletion protection")
print("[PASS] Controlled recovery")
print("[PASS] Audit and quarantine validation")
print("[PASS] Customer state reconciliation")
print("[PASS] Original Bronze tables unchanged")
print("[PASS] Phase 14.6-14.10 completed")

# COMMAND ----------
