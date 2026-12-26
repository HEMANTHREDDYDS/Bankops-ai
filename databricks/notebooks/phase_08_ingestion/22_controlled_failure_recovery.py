# Databricks notebook source
import json
import time

from uuid import uuid4
from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid4().hex

SOURCE_TABLE = "bankops.bronze.transactions"
RECOVERY_TABLE = f"bankops.incidents.recovery_test_{RUN_ID}"
RECOVERY_LOG = "bankops.incidents.recovery_events"

# Capture a fixed Delta version for independent validation.
BASELINE_VERSION = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

source = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
)

SOURCE_COUNT = source.count()

SOURCE_AMOUNT = source.agg(
    F.sum("amount_pence")
).first()[0]

assert SOURCE_COUNT == 10000
assert SOURCE_AMOUNT == 497476727

spark.sql(f"""
CREATE TABLE {RECOVERY_TABLE}
LIKE {SOURCE_TABLE}
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {RECOVERY_LOG} (
    run_id STRING,
    event_type STRING,
    status STRING,
    records_present BIGINT,
    records_missing BIGINT,
    details STRING,
    event_timestamp TIMESTAMP
)
USING DELTA
""")


def log_event(event_type, status, present, missing, details):
    record = [(
        RUN_ID,
        event_type,
        status,
        present,
        missing,
        details
    )]

    (
        spark.createDataFrame(
            record,
            """
            run_id STRING,
            event_type STRING,
            status STRING,
            records_present LONG,
            records_missing LONG,
            details STRING
            """
        )
        .withColumn(
            "event_timestamp",
            F.current_timestamp()
        )
        .write.mode("append")
        .saveAsTable(RECOVERY_LOG)
    )


def safe_merge(df):
    view = f"recovery_source_{uuid4().hex}"

    df.createOrReplaceTempView(view)

    try:
        spark.sql(f"""
            MERGE INTO {RECOVERY_TABLE} t
            USING {view} s
            ON t.transaction_id = s.transaction_id
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView(view)


assert spark.table(RECOVERY_TABLE).count() == 0

log_event(
    "INITIALIZATION",
    "SUCCESS",
    0,
    SOURCE_COUNT,
    "Isolated recovery sandbox initialized"
)

print("Run ID:", RUN_ID)
print("Recovery table:", RECOVERY_TABLE)
print("Baseline Delta version:", BASELINE_VERSION)
print("Source records:", SOURCE_COUNT)

print("[PASS] Recovery sandbox initialized")

# COMMAND ----------

class SimulatedPipelineFailure(RuntimeError):
    pass


partial_source = source.orderBy(
    "transaction_id"
).limit(4000)

failure_detected = False

try:
    safe_merge(partial_source)

    partial_count = spark.table(
        RECOVERY_TABLE
    ).count()

    assert partial_count == 4000

    # Simulate failure after Delta commit but before
    # the completion event is recorded.
    raise SimulatedPipelineFailure(
        "Pipeline interrupted after partial commit"
    )

except SimulatedPipelineFailure as error:
    failure_detected = True

    committed = spark.table(
        RECOVERY_TABLE
    ).count()

    missing = SOURCE_COUNT - committed

    log_event(
        "INGESTION_FAILURE",
        "FAILED",
        committed,
        missing,
        str(error)
    )

    print("[DETECTED]", str(error))

assert failure_detected
assert committed == 4000
assert missing == 6000

print("\nCommitted records:", committed)
print("Missing records:", missing)
print("Completion recorded: NO")

print("[PASS] Controlled pipeline failure simulated")

# COMMAND ----------

recovery_started = time.perf_counter()

target = spark.table(RECOVERY_TABLE)

# Reject unexpected or conflicting target records.
assert target.exceptAll(source).limit(1).count() == 0

assert target.count() == (
    target.select("transaction_id").distinct().count()
)

missing_records = source.join(
    target.select("transaction_id"),
    on="transaction_id",
    how="left_anti"
)

missing_count = missing_records.count()

assert missing_count == 6000

log_event(
    "RECOVERY_INVESTIGATION",
    "SUCCESS",
    target.count(),
    missing_count,
    "Partial commit identified; no conflicting records"
)

# Explicit approval for the isolated recovery experiment.
RECOVERY_APPROVED = True

assert RECOVERY_APPROVED is True

before_count = target.count()

safe_merge(missing_records)

recovered = spark.table(RECOVERY_TABLE)

after_count = recovered.count()

inserted = after_count - before_count

assert inserted == 6000
assert after_count == SOURCE_COUNT

assert source.exceptAll(recovered).limit(1).count() == 0
assert recovered.exceptAll(source).limit(1).count() == 0

recovery_seconds = round(
    time.perf_counter() - recovery_started,
    3
)

log_event(
    "RECOVERY_COMPLETED",
    "SUCCESS",
    after_count,
    0,
    f"Recovered {inserted} missing records"
)

print("Previously committed:", before_count)
print("Missing records recovered:", inserted)
print("Total recovered records:", after_count)
print("Investigation and recovery seconds:", recovery_seconds)

print("[PASS] Controlled recovery completed")

# COMMAND ----------

# Replay the complete original batch.
before_replay = spark.table(RECOVERY_TABLE).count()

safe_merge(source)

final_target = spark.table(RECOVERY_TABLE)

after_replay = final_target.count()

replay_inserted = after_replay - before_replay

assert replay_inserted == 0
assert after_replay == SOURCE_COUNT

duplicate_count = after_replay - (
    final_target.select("transaction_id")
    .distinct()
    .count()
)

assert duplicate_count == 0

recovered_amount = final_target.agg(
    F.sum("amount_pence")
).first()[0]

assert recovered_amount == SOURCE_AMOUNT

assert source.exceptAll(final_target).limit(1).count() == 0
assert final_target.exceptAll(source).limit(1).count() == 0

# Verify original Bronze against its fixed historical version.
current_bronze = spark.table(SOURCE_TABLE)

current_version = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

assert current_version == BASELINE_VERSION

assert current_bronze.exceptAll(source).limit(1).count() == 0
assert source.exceptAll(current_bronze).limit(1).count() == 0

log_event(
    "REPLAY_VALIDATION",
    "SUCCESS",
    after_replay,
    0,
    "Replay inserted zero records; Bronze unchanged"
)

events = spark.table(RECOVERY_LOG).filter(
    F.col("run_id") == RUN_ID
)

display(events.orderBy("event_timestamp"))

summary = {
    "phase": "8.9",
    "source_records": SOURCE_COUNT,
    "failure_detected": failure_detected,
    "records_committed_before_failure": committed,
    "missing_records_detected": missing_count,
    "records_recovered": inserted,
    "final_recovered_records": after_replay,
    "recovery_seconds": recovery_seconds,
    "recovery_success_rate_percent": round(
        inserted / missing_count * 100, 2
    ),
    "duplicate_records": duplicate_count,
    "replay_records_inserted": replay_inserted,
    "source_amount_pence": SOURCE_AMOUNT,
    "recovered_amount_pence": recovered_amount,
    "financial_difference_pence": (
        recovered_amount - SOURCE_AMOUNT
    ),
    "recovery_events_logged": events.count(),
    "original_bronze_version_unchanged": (
        current_version == BASELINE_VERSION
    ),
    "status": "PASS"
}

print("=" * 60)
print("BANKOPS AI - CONTROLLED FAILURE AND RECOVERY")
print("=" * 60)
print(json.dumps(summary, indent=2))

print("[PASS] Phase 8.9 completed")

# COMMAND ----------

