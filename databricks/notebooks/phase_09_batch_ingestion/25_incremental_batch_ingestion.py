# Databricks notebook source
import json
import time
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid4().hex
SOURCE_TABLE = "bankops.bronze.accounts"
TARGET_TABLE = f"bankops.incidents.incremental_test_{RUN_ID}"
WATERMARK_TABLE = "bankops.monitoring.ingestion_watermarks"
LOOKBACK_HOURS = 48

spark.sql("CREATE SCHEMA IF NOT EXISTS bankops.incidents")
spark.sql("CREATE SCHEMA IF NOT EXISTS bankops.monitoring")

BASELINE_VERSION = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

source = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
)

SOURCE_COUNT = source.count()

assert SOURCE_COUNT == 2000, "Unexpected source count"

INITIAL_WATERMARK = source.agg(
    F.max("updated_at")
).first()[0]

assert INITIAL_WATERMARK is not None

NEW_WATERMARK = INITIAL_WATERMARK + timedelta(hours=1)
LATE_TIMESTAMP = INITIAL_WATERMARK - timedelta(hours=1)

# Create isolated sandbox.
spark.sql(f"""
CREATE TABLE {TARGET_TABLE}
USING DELTA
AS SELECT *
FROM {SOURCE_TABLE}
VERSION AS OF {BASELINE_VERSION}
""")

# Create persistent watermark table.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} (
    pipeline_id STRING NOT NULL,
    entity STRING NOT NULL,
    watermark TIMESTAMP NOT NULL,
    updated_at TIMESTAMP
)
USING DELTA
""")


def read_watermark():
    rows = (
        spark.table(WATERMARK_TABLE)
        .filter(F.col("pipeline_id") == RUN_ID)
        .select("watermark")
        .collect()
    )

    assert len(rows) == 1, "Invalid watermark state"

    return rows[0]["watermark"]


def save_watermark(batch):
    watermark_df = (
        batch.agg(F.max("updated_at").alias("watermark"))
        .filter(F.col("watermark").isNotNull())
        .withColumn("pipeline_id", F.lit(RUN_ID))
        .withColumn("entity", F.lit("accounts"))
        .withColumn("updated_at", F.current_timestamp())
        .select(
            "pipeline_id",
            "entity",
            "watermark",
            "updated_at"
        )
    )

    view = f"watermark_{uuid4().hex}"

    watermark_df.createOrReplaceTempView(view)

    try:
        spark.sql(f"""
            MERGE INTO {WATERMARK_TABLE} t
            USING {view} s
            ON t.pipeline_id = s.pipeline_id

            WHEN MATCHED AND s.watermark > t.watermark
            THEN UPDATE SET *

            WHEN NOT MATCHED THEN INSERT *
        """).collect()
    finally:
        spark.catalog.dropTempView(view)


def assert_equal(left, right):
    right = right.select(*left.columns)

    assert left.exceptAll(right).limit(1).count() == 0, (
        "Expected records missing or different"
    )

    assert right.exceptAll(left).limit(1).count() == 0, (
        "Unexpected target records"
    )


# Initialize persistent watermark.
save_watermark(source)

assert spark.catalog.tableExists(TARGET_TABLE)
assert spark.catalog.tableExists(WATERMARK_TABLE)

assert read_watermark() == INITIAL_WATERMARK
assert spark.table(TARGET_TABLE).count() == SOURCE_COUNT

assert_equal(source, spark.table(TARGET_TABLE))

print("Run ID:", RUN_ID)
print("Target:", TARGET_TABLE)
print("Source records:", SOURCE_COUNT)
print("Initial watermark:", INITIAL_WATERMARK)
print("Expected watermark:", NEW_WATERMARK)

print("[PASS] Sandbox created")
print("[PASS] Persistent watermark initialized")
print("[PASS] Cell 1 completed")

# COMMAND ----------

eligible = (
    source.filter(
        (F.col("updated_at") < F.lit(
            INITIAL_WATERMARK - timedelta(hours=2)
        ))
        & F.col("status").isin("ACTIVE", "FROZEN")
    )
    .orderBy("account_id")
    .limit(170)
)

assert eligible.count() == 170

update_keys = (
    eligible.orderBy("account_id")
    .limit(100)
    .select("account_id")
)

remaining = eligible.join(
    update_keys, "account_id", "left_anti"
)

late_keys = (
    remaining.orderBy("account_id")
    .limit(20)
    .select("account_id")
)

remaining = remaining.join(
    late_keys, "account_id", "left_anti"
)

new_keys = (
    remaining.orderBy("account_id")
    .limit(50)
    .select("account_id")
)


def change_status():
    return (
        F.when(F.col("status") == "ACTIVE", "FROZEN")
        .otherwise("ACTIVE")
    )


# 100 regular updates.
updated_accounts = (
    source.join(update_keys, "account_id", "inner")
    .withColumn("status", change_status())
    .withColumn("updated_at", F.lit(NEW_WATERMARK))
)

# 50 new accounts.
new_accounts = (
    source.join(new_keys, "account_id", "inner")
    .withColumn(
        "account_id",
        F.concat(
            F.lit("INCREMENTAL_NEW_"),
            F.col("account_id")
        )
    )
    .withColumn("updated_at", F.lit(NEW_WATERMARK))
)

# 20 late-arriving updates.
late_accounts = (
    source.join(late_keys, "account_id", "inner")
    .withColumn("status", change_status())
    .withColumn("updated_at", F.lit(LATE_TIMESTAMP))
)

# 10 stale updates with conflicting older payloads.
stale_accounts = (
    updated_accounts.orderBy("account_id")
    .limit(10)
    .withColumn("status", change_status())
    .withColumn("updated_at", F.lit(LATE_TIMESTAMP))
)

regular_batch = updated_accounts.unionByName(new_accounts)
late_batch = late_accounts.unionByName(stale_accounts)

assert updated_accounts.count() == 100
assert new_accounts.count() == 50
assert late_accounts.count() == 20
assert stale_accounts.count() == 10

assert regular_batch.count() == 150
assert late_batch.count() == 30

assert (
    regular_batch.select("account_id").distinct().count()
    == 150
)

assert (
    late_batch.select("account_id").distinct().count()
    == 30
)

print(json.dumps({
    "regular_updates": 100,
    "new_accounts": 50,
    "late_updates": 20,
    "stale_updates": 10,
    "total_incoming_records": 180
}, indent=2))

print("[PASS] Cell 2 completed")

# COMMAND ----------

def incremental_load(batch, fail_after_merge=False):
    started = time.perf_counter()
    watermark = read_watermark()

    # Validate incoming records.
    invalid = batch.filter(
        F.col("account_id").isNull()
        | (F.trim(F.col("account_id")) == "")
        | F.col("updated_at").isNull()
        | F.col("opening_balance_pence").isNull()
        | (F.col("opening_balance_pence") < 0)
    ).count()

    assert invalid == 0, f"Invalid records: {invalid}"

    # Apply 48-hour lookback.
    candidates = batch.filter(
        F.col("updated_at") >= F.lit(
            watermark - timedelta(hours=LOOKBACK_HOURS)
        )
    )

    candidate_count = candidates.count()

    assert (
        candidates.select("account_id").distinct().count()
        == candidate_count
    ), "Duplicate incoming keys"

    target = spark.table(TARGET_TABLE)

    comparison = candidates.alias("s").join(
        target.alias("t"),
        F.col("s.account_id") == F.col("t.account_id"),
        "left"
    )

    # Detect equal-timestamp payload conflicts.
    payload_difference = F.lit(False)

    for column in candidates.columns:
        if column not in ("account_id", "updated_at"):
            payload_difference = (
                payload_difference
                | ~F.col(f"s.{column}").eqNullSafe(
                    F.col(f"t.{column}")
                )
            )

    conflicts = comparison.filter(
        (F.col("s.updated_at") == F.col("t.updated_at"))
        & payload_difference
    ).count()

    assert conflicts == 0, "Equal-timestamp conflicts"

    # Classify changes.
    inserted = comparison.filter(
        F.col("t.account_id").isNull()
    ).count()

    updated = comparison.filter(
        F.col("s.updated_at") > F.col("t.updated_at")
    ).count()

    stale_ignored = comparison.filter(
        F.col("s.updated_at") < F.col("t.updated_at")
    ).count()

    unchanged = comparison.filter(
        F.col("s.updated_at") == F.col("t.updated_at")
    ).count()

    assert candidate_count == (
        inserted + updated + stale_ignored + unchanged
    ), "Classification mismatch"

    before_count = target.count()

    # Execute Delta MERGE.
    view = f"incremental_{uuid4().hex}"

    candidates.createOrReplaceTempView(view)

    try:
        spark.sql(f"""
            MERGE INTO {TARGET_TABLE} t
            USING {view} s
            ON t.account_id = s.account_id

            WHEN MATCHED
                AND s.updated_at > t.updated_at
            THEN UPDATE SET *

            WHEN NOT MATCHED THEN INSERT *
        """).collect()
    finally:
        spark.catalog.dropTempView(view)

    # Read committed target without REFRESH TABLE.
    final_target = spark.table(TARGET_TABLE)
    final_count = final_target.count()

    assert final_count == before_count + inserted, (
        "Target count mismatch"
    )

    assert (
        final_target.select("account_id").distinct().count()
        == final_count
    ), "Duplicate target keys"

    # Reconcile committed records.
    verified = candidates.alias("s").join(
        final_target.alias("t"),
        F.col("s.account_id") == F.col("t.account_id"),
        "left"
    )

    unresolved = verified.filter(
        F.col("t.account_id").isNull()
        | (F.col("t.updated_at") < F.col("s.updated_at"))
        | (
            (F.col("t.updated_at") == F.col("s.updated_at"))
            & payload_difference
        )
    ).count()

    assert unresolved == 0, (
        f"Unreconciled records: {unresolved}"
    )

    # Simulate failure after data commit.
    if fail_after_merge:
        raise RuntimeError("SIMULATED_WATERMARK_FAILURE")

    # Advance watermark only after reconciliation.
    if candidate_count > 0:
        save_watermark(candidates)

    assert read_watermark() >= watermark, (
        "Watermark regression"
    )

    return {
        "candidate_records": candidate_count,
        "inserted": inserted,
        "updated": updated,
        "stale_ignored": stale_ignored,
        "unchanged": unchanged,
        "duration_seconds": round(
            time.perf_counter() - started, 3
        )
    }


# Controlled failure experiment.
assert read_watermark() == INITIAL_WATERMARK, (
    "Expected initial watermark"
)

assert spark.table(TARGET_TABLE).count() == SOURCE_COUNT, (
    "Expected fresh sandbox with 2000 accounts"
)

failure_detected = False

try:
    incremental_load(
        regular_batch,
        fail_after_merge=True
    )
except RuntimeError as error:
    if str(error) != "SIMULATED_WATERMARK_FAILURE":
        raise

    failure_detected = True
    print("[DETECTED] Simulated failure after MERGE")

assert failure_detected

assert spark.table(TARGET_TABLE).count() == 2050
assert read_watermark() == INITIAL_WATERMARK

print("[PASS] Data committed before failure")
print("[PASS] Watermark preserved during failure")

# Retry the same batch.
retry_result = incremental_load(regular_batch)

print(json.dumps(retry_result, indent=2))

assert retry_result["inserted"] == 0
assert retry_result["updated"] == 0
assert retry_result["unchanged"] == 150

assert read_watermark() == NEW_WATERMARK, (
    f"Expected {NEW_WATERMARK}, got {read_watermark()}"
)

actual_regular = spark.table(TARGET_TABLE).join(
    regular_batch.select("account_id"),
    "account_id",
    "inner"
)

assert_equal(regular_batch, actual_regular)

print("[PASS] All 150 regular changes reconciled")
print("[PASS] Idempotent failure recovery")
print("[PASS] Persistent watermark advanced")
print("[PASS] Cell 3 completed")

# COMMAND ----------

watermark_before_late = read_watermark()

assert watermark_before_late == NEW_WATERMARK, (
    "Unexpected watermark before late arrivals"
)

# Strict watermark filtering would miss late arrivals.
strict_candidates = late_batch.filter(
    F.col("updated_at") > F.lit(watermark_before_late)
).count()

assert strict_candidates == 0

# Inspect existing target state.
comparison = late_batch.alias("s").join(
    spark.table(TARGET_TABLE).alias("t"),
    "account_id",
    "inner"
)

pending_updates = comparison.filter(
    F.col("s.updated_at") > F.col("t.updated_at")
).count()

already_applied = comparison.filter(
    F.col("s.updated_at") == F.col("t.updated_at")
).count()

stale_count = comparison.filter(
    F.col("s.updated_at") < F.col("t.updated_at")
).count()

assert pending_updates + already_applied == 20
assert stale_count == 10

# Process late arrivals.
late_result = incremental_load(late_batch)

print(json.dumps(late_result, indent=2))

assert late_result["candidate_records"] == 30
assert late_result["inserted"] == 0
assert late_result["updated"] == pending_updates
assert late_result["stale_ignored"] == 10

# Verify all late records.
actual_late = spark.table(TARGET_TABLE).join(
    late_accounts.select("account_id"),
    "account_id",
    "inner"
)

assert_equal(late_accounts, actual_late)

verified_late_updates = actual_late.count()

assert verified_late_updates == 20
assert read_watermark() == watermark_before_late

# Replay both batches.
regular_replay = incremental_load(regular_batch)
late_replay = incremental_load(late_batch)

assert regular_replay["inserted"] == 0
assert regular_replay["updated"] == 0

assert late_replay["inserted"] == 0
assert late_replay["updated"] == 0
assert late_replay["stale_ignored"] == 10

assert read_watermark() == NEW_WATERMARK
assert spark.table(TARGET_TABLE).count() == 2050

cell4_summary = {
    "strict_watermark_candidates": strict_candidates,
    "late_updates_verified": verified_late_updates,
    "newly_applied_late_updates": late_result["updated"],
    "previously_applied_late_updates": already_applied,
    "stale_updates_ignored": late_result["stale_ignored"],
    "replay_inserts": 0,
    "replay_updates": 0,
    "watermark_unchanged": True,
    "final_accounts": 2050,
    "status": "PASS"
}

print(json.dumps(cell4_summary, indent=2))

print("[PASS] Twenty late updates verified")
print("[PASS] Ten stale updates ignored")
print("[PASS] Watermark regression prevented")
print("[PASS] Replay protection validated")
print("[PASS] Cell 4 completed")

# COMMAND ----------

# Construct expected final state.
changed_keys = (
    updated_accounts.select("account_id")
    .unionByName(late_accounts.select("account_id"))
)

expected_target = (
    source.join(changed_keys, "account_id", "left_anti")
    .unionByName(updated_accounts)
    .unionByName(late_accounts)
    .unionByName(new_accounts)
)

final_target = spark.table(TARGET_TABLE)

expected_count = expected_target.count()
actual_count = final_target.count()

assert expected_count == 2050
assert actual_count == 2050

assert_equal(expected_target, final_target)

duplicates = actual_count - (
    final_target.select("account_id").distinct().count()
)

assert duplicates == 0

print("[PASS] Record-level reconciliation")
print("[PASS] Zero duplicate primary keys")

# Financial reconciliation.
expected_balance = expected_target.agg(
    F.sum("opening_balance_pence")
).first()[0]

actual_balance = final_target.agg(
    F.sum("opening_balance_pence")
).first()[0]

financial_difference = actual_balance - expected_balance

assert financial_difference == 0

print("[PASS] Financial reconciliation")

# Verify original Bronze protection.
current_bronze_version = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

assert current_bronze_version == BASELINE_VERSION

assert_equal(source, spark.table(SOURCE_TABLE))

print("[PASS] Original Bronze data unchanged")

# Final recovery validation.
assert failure_detected
assert read_watermark() == NEW_WATERMARK
assert verified_late_updates == 20
assert late_result["stale_ignored"] == 10
assert cell4_summary["status"] == "PASS"

assert retry_result["inserted"] == 0
assert retry_result["updated"] == 0

assert regular_replay["inserted"] == 0
assert regular_replay["updated"] == 0
assert late_replay["inserted"] == 0
assert late_replay["updated"] == 0

print("[PASS] Persistent watermark validated")
print("[PASS] Failure recovery and replay validated")

# Generate evidence.
summary = {
    "phase": "9.5-9.9",
    "run_id": RUN_ID,
    "ingestion_strategy": "INCREMENTAL_WATERMARK_MERGE",
    "initial_accounts": SOURCE_COUNT,
    "incoming_change_records": 180,
    "new_accounts": 50,
    "regular_updates": 100,
    "regular_changes_verified": 150,
    "late_updates_recovered": verified_late_updates,
    "stale_updates_ignored": late_result["stale_ignored"],
    "final_accounts": actual_count,
    "duplicate_primary_keys": duplicates,
    "lookback_hours": LOOKBACK_HOURS,
    "initial_watermark": str(INITIAL_WATERMARK),
    "final_watermark": str(read_watermark()),
    "watermark_reconciled": True,
    "strict_watermark_late_candidates": strict_candidates,
    "failure_detected": failure_detected,
    "failure_recovery": "PASS",
    "recovery_records_inserted": retry_result["inserted"],
    "recovery_records_updated": retry_result["updated"],
    "replay_records_inserted": (
        regular_replay["inserted"]
        + late_replay["inserted"]
    ),
    "replay_records_updated": (
        regular_replay["updated"]
        + late_replay["updated"]
    ),
    "expected_opening_balance_pence": expected_balance,
    "actual_opening_balance_pence": actual_balance,
    "financial_difference_pence": financial_difference,
    "original_bronze_version_unchanged": True,
    "source_target_equality": "PASS",
    "status": "PASS"
}

output = Path(
    "/Volumes/bankops/incidents/evidence/"
    f"phase_09_incremental_{RUN_ID}.json"
)

if output.exists():
    assert json.loads(output.read_text()) == summary
else:
    with output.open("x", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)

assert json.loads(output.read_text()) == summary

print("=" * 60)
print("BANKOPS AI - INCREMENTAL BATCH INGESTION")
print("=" * 60)

print(json.dumps(summary, indent=2))

print("\nEvidence:", output)
print("[PASS] Phase 9 incremental ingestion completed")

# COMMAND ----------
