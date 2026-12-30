# Databricks notebook source
import json
import uuid
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex

CUSTOMER_TABLE = "bankops.bronze.customers"
CDC_TABLE = "bankops.bronze.customer_changes"

TARGET_TABLE = f"bankops.incidents.customer_cdc_state_{RUN_ID}"


def table_version(table_name):
    return (
        spark.sql(f"DESCRIBE HISTORY {table_name}")
        .agg(F.max("version"))
        .first()[0]
    )


def snapshot(table_name, version):
    return (
        spark.read
        .option("versionAsOf", version)
        .table(table_name)
    )


CUSTOMER_VERSION = table_version(CUSTOMER_TABLE)
CDC_VERSION = table_version(CDC_TABLE)

customers = snapshot(CUSTOMER_TABLE, CUSTOMER_VERSION)
changes = snapshot(CDC_TABLE, CDC_VERSION)

CUSTOMER_COLUMNS = customers.columns

initial_count = customers.count()
event_count = changes.count()

operation_counts = {
    row["operation"]: row["count"]
    for row in changes.groupBy("operation").count().collect()
}

assert initial_count == 1000
assert event_count == 205

assert changes.select("event_id").distinct().count() == event_count
assert changes.select("event_sequence").distinct().count() == event_count

assert operation_counts == {
    "INSERT": 50,
    "UPDATE": 131,
    "DELETE": 24,
}

invalid_events = changes.filter(
    F.col("event_id").isNull()
    | F.col("customer_id").isNull()
    | F.col("event_sequence").isNull()
    | (F.col("event_sequence") <= 0)
    | F.col("event_timestamp").isNull()
    | (
        F.col("ingestion_timestamp")
        < F.col("event_timestamp")
    )
).count()

assert invalid_events == 0

changes_ordered = changes.withColumn(
    "execution_wave",
    F.row_number().over(
        Window.partitionBy("customer_id")
        .orderBy("event_sequence")
    ),
)

total_waves = changes_ordered.agg(
    F.max("execution_wave")
).first()[0]

display(changes.groupBy("operation").count())

print("Initial customers:", initial_count)
print("CDC events:", event_count)
print("Execution waves:", total_waves)
print("[PASS] Cell 1 completed")

# COMMAND ----------

state = customers.select(
    "customer_id",
    F.struct(*CUSTOMER_COLUMNS).alias("payload"),
    F.lit(0).cast("bigint").alias("last_event_sequence"),
    F.lit(None).cast("string").alias("last_event_id"),
    F.lit(False).alias("is_deleted"),
)

view_name = f"cdc_initial_{RUN_ID}"

state.createOrReplaceTempView(view_name)

spark.sql(f"""
    CREATE TABLE {TARGET_TABLE}
    USING DELTA
    AS SELECT * FROM {view_name}
""").collect()

target = spark.table(TARGET_TABLE)

assert target.count() == 1000
assert target.filter(F.col("is_deleted")).count() == 0

assert target.select(
    "customer_id"
).distinct().count() == 1000


def merge_wave(frame):
    merge_view = f"cdc_merge_{RUN_ID}"

    frame.createOrReplaceTempView(merge_view)

    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS t
        USING {merge_view} AS s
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
            customer_id,
            payload,
            last_event_sequence,
            last_event_id,
            is_deleted
        )
        VALUES (
            s.customer_id,
            s.`after`,
            s.event_sequence,
            s.event_id,
            FALSE
        )
    """).collect()


print("Initial customer state:", target.count())

print("[PASS] Isolated CDC target created")
print("[PASS] Sequence tracking enabled")
print("[PASS] Deletion tombstones enabled")
print("[PASS] Delta MERGE initialized")
print("[PASS] Cell 2 completed")

# COMMAND ----------

applied_events = 0

for wave_number in range(1, total_waves + 1):
    wave = changes_ordered.filter(
        F.col("execution_wave") == wave_number
    ).drop("execution_wave")

    wave_count = wave.count()

    assert (
        wave.select("customer_id").distinct().count()
        == wave_count
    )

    joined = wave.alias("e").join(
        spark.table(TARGET_TABLE).alias("t"),
        F.col("e.customer_id") == F.col("t.customer_id"),
        "left",
    )

    target_missing = F.col("t.customer_id").isNull()

    target_deleted = F.coalesce(
        F.col("t.is_deleted"),
        F.lit(False),
    )

    newer_sequence = (
        F.col("e.event_sequence")
        > F.coalesce(F.col("t.last_event_sequence"), F.lit(0))
    )

    before_matches = F.col("e.before").eqNullSafe(
        F.col("t.payload")
    )

    after_matches_id = F.col(
        "e.after.customer_id"
    ).eqNullSafe(F.col("e.customer_id"))

    valid_insert = (
        (F.col("e.operation") == "INSERT")
        & (target_missing | target_deleted)
        & F.col("e.before").isNull()
        & F.col("e.after").isNotNull()
        & after_matches_id
    )

    valid_update = (
        (F.col("e.operation") == "UPDATE")
        & ~target_missing
        & ~target_deleted
        & F.col("e.before").isNotNull()
        & before_matches
        & F.col("e.after").isNotNull()
        & after_matches_id
    )

    valid_delete = (
        (F.col("e.operation") == "DELETE")
        & ~target_missing
        & ~target_deleted
        & F.col("e.before").isNotNull()
        & before_matches
        & F.col("e.after").isNull()
    )

    valid_transition = newer_sequence & (
        valid_insert | valid_update | valid_delete
    )

    invalid = joined.filter(
        ~F.coalesce(valid_transition, F.lit(False))
    ).count()

    assert invalid == 0, f"Invalid CDC transition in wave {wave_number}"

    merge_wave(wave)

    applied_events += wave_count

    print(
        f"[PASS] Wave {wave_number}: "
        f"{wave_count} events applied"
    )

target = spark.table(TARGET_TABLE)

current_customers = target.filter(
    ~F.col("is_deleted")
).count()

deleted_customers = target.filter(
    F.col("is_deleted")
).count()

assert applied_events == 205
assert current_customers == 1026
assert deleted_customers == 24

print("\nCDC EVENTS APPLIED")
print("Inserts:", operation_counts["INSERT"])
print("Updates:", operation_counts["UPDATE"])
print("Deletes:", operation_counts["DELETE"])
print("Current customers:", current_customers)
print("Deletion tombstones:", deleted_customers)

print("[PASS] Before and after snapshots validated")
print("[PASS] Ordered CDC application")
print("[PASS] Cell 3 completed")

# COMMAND ----------

latest_events = (
    changes.withColumn(
        "position",
        F.row_number().over(
            Window.partitionBy("customer_id")
            .orderBy(F.col("event_sequence").desc())
        ),
    )
    .filter(F.col("position") == 1)
    .drop("position")
)

untouched = customers.join(
    latest_events.select("customer_id"),
    "customer_id",
    "left_anti",
)

latest_active = (
    latest_events
    .filter(F.col("operation") != "DELETE")
    .select("after.*")
    .select(*CUSTOMER_COLUMNS)
)

expected = untouched.unionByName(latest_active)

target = spark.table(TARGET_TABLE)

actual = target.filter(
    ~F.col("is_deleted")
).select("payload.*").select(*CUSTOMER_COLUMNS)

missing = expected.exceptAll(actual).count()
unexpected = actual.exceptAll(expected).count()

assert missing == unexpected == 0
assert expected.count() == actual.count() == 1026

before_replay_version = table_version(TARGET_TABLE)

before_replay = snapshot(
    TARGET_TABLE,
    before_replay_version,
)

eligible_replays = (
    changes.alias("e")
    .join(
        before_replay.alias("t"),
        "customer_id",
        "left",
    )
    .filter(
        F.col("e.event_sequence")
        > F.coalesce(F.col("t.last_event_sequence"), F.lit(0))
    )
    .count()
)

assert eligible_replays == 0

for wave_number in range(1, total_waves + 1):
    merge_wave(
        changes_ordered.filter(
            F.col("execution_wave") == wave_number
        ).drop("execution_wave")
    )

after_replay = spark.table(TARGET_TABLE)

replay_missing = before_replay.exceptAll(after_replay).count()
replay_unexpected = after_replay.exceptAll(before_replay).count()

assert replay_missing == replay_unexpected == 0

duplicates = (
    after_replay.count()
    - after_replay.select("customer_id").distinct().count()
)

assert duplicates == 0
assert table_version(CUSTOMER_TABLE) == CUSTOMER_VERSION
assert table_version(CDC_TABLE) == CDC_VERSION

result = {
    "phase": "14.1-14.5",
    "run_id": RUN_ID,
    "initial_customers": initial_count,
    "cdc_events": event_count,
    "insert_events": operation_counts["INSERT"],
    "update_events": operation_counts["UPDATE"],
    "delete_events": operation_counts["DELETE"],
    "execution_waves": total_waves,
    "applied_events": applied_events,
    "invalid_events": invalid_events,
    "current_customers": current_customers,
    "deletion_tombstones": deleted_customers,
    "expected_customers": expected.count(),
    "duplicate_primary_keys": duplicates,
    "missing_records": missing,
    "unexpected_records": unexpected,
    "replayed_events": event_count,
    "eligible_replays": eligible_replays,
    "replay_state_unchanged": True,
    "original_bronze_versions_unchanged": True,
    "target_table": TARGET_TABLE,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_14_cdc_merge_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - CUSTOMER CDC MERGE")
print("=" * 60)

print(json.dumps(result, indent=2))
print("\nEvidence:", evidence_path)

print("[PASS] INSERT processing")
print("[PASS] UPDATE processing")
print("[PASS] DELETE processing")
print("[PASS] Ordered event application")
print("[PASS] Customer state reconstruction")
print("[PASS] Duplicate replay protection")
print("[PASS] Original Bronze tables unchanged")
print("[PASS] Phase 14.1-14.5 completed")

# COMMAND ----------
