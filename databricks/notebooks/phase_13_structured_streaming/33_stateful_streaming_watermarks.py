# Databricks notebook source
import json
import uuid
from pathlib import Path

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex
SOURCE_TABLE = "bankops.bronze.transactions"

RAW_TABLE = f"bankops.incidents.stateful_raw_{RUN_ID}"
VALID_TABLE = f"bankops.incidents.stateful_valid_{RUN_ID}"
WINDOW_TABLE = f"bankops.incidents.stateful_windows_{RUN_ID}"
RECOVERED_TABLE = f"bankops.incidents.stateful_recovered_{RUN_ID}"

QUARANTINE_TABLE = (
    f"bankops.quarantine.streaming_late_events_{RUN_ID}"
)

CHECKPOINT_ROOT = (
    f"/Volumes/bankops/bronze/checkpoints/stateful/{RUN_ID}"
)


def bronze_version():
    return (
        spark.sql(f"DESCRIBE HISTORY {SOURCE_TABLE}")
        .agg(F.max("version"))
        .first()[0]
    )


def create_test_table(frame, table_name):
    view_name = f"stateful_temp_{uuid.uuid4().hex}"

    frame.createOrReplaceTempView(view_name)

    spark.sql(f"""
        CREATE TABLE {table_name}
        USING DELTA
        AS SELECT * FROM {view_name}
    """).collect()


BASELINE_VERSION = bronze_version()

source_records = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
    .select("transaction_id", "amount_pence")
    .orderBy("transaction_id")
    .limit(7)
    .collect()
)

EVENT_TIMES = [
    "2026-12-24 12:00:30",
    "2026-12-24 12:02:00",
    "2026-12-24 12:12:00",
    "2026-12-24 12:13:00",
    "2026-12-24 12:08:00",
    "2026-12-24 11:40:00",
    "2026-12-24 12:40:00",
]

events = [
    (
        row["transaction_id"],
        row["amount_pence"],
        EVENT_TIMES[index],
    )
    for index, row in enumerate(source_records)
]


def event_frame(indices):
    return (
        spark.createDataFrame(
            [events[index] for index in indices],
            "transaction_id STRING, amount_pence BIGINT, event_time_text STRING",
        )
        .select(
            "transaction_id",
            "amount_pence",
            F.to_timestamp("event_time_text").alias("event_time"),
        )
    )


def publish_events(indices):
    (
        event_frame(indices)
        .write.format("delta")
        .mode("append")
        .saveAsTable(RAW_TABLE)
    )


create_test_table(
    event_frame([0, 1, 2]),
    RAW_TABLE,
)

assert spark.table(RAW_TABLE).count() == 3

print("Watermark delay: 10 minutes")
print("Window duration: 5 minutes")
print("Initial events: 3")
print("[PASS] Cell 1 completed")

# COMMAND ----------

def run_deduplication():
    stream = (
        spark.readStream.table(RAW_TABLE)
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["transaction_id"])
    )

    query = (
        stream.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            f"{CHECKPOINT_ROOT}/deduplication",
        )
        .trigger(availableNow=True)
        .toTable(VALID_TABLE)
    )

    query.awaitTermination()
    assert query.exception() is None

    return str(query.id)


query_id = run_deduplication()

assert spark.table(VALID_TABLE).count() == 3

publish_events([3])

assert run_deduplication() == query_id
assert spark.table(VALID_TABLE).count() == 4

publish_events([2, 4, 5])

assert run_deduplication() == query_id

raw = spark.table(RAW_TABLE)
valid = spark.table(VALID_TABLE)

assert raw.count() == 7
assert valid.count() == 5

accepted_ids = {
    row["transaction_id"]
    for row in valid.select("transaction_id").collect()
}

assert events[4][0] in accepted_ids
assert events[5][0] not in accepted_ids

duplicate_output = valid.filter(
    F.col("transaction_id") == events[2][0]
).count()

assert duplicate_output == 1

late_records = raw.join(
    valid.select("transaction_id"),
    "transaction_id",
    "left_anti",
)

assert late_records.count() == 1
assert late_records.first()["transaction_id"] == events[5][0]

create_test_table(
    late_records.withColumn(
        "rejection_reason",
        F.lit("EXPIRED_WATERMARK"),
    ),
    QUARANTINE_TABLE,
)

assert spark.table(QUARANTINE_TABLE).count() == 1

display(spark.table(QUARANTINE_TABLE))

print("Raw records:", raw.count())
print("Accepted unique records:", valid.count())
print("Duplicates removed:", 1)
print("Acceptable late events retained:", 1)
print("Excessively late events quarantined:", 1)

print("\n[PASS] Stateful deduplication")
print("[PASS] Watermark-based late-event detection")
print("[PASS] Quarantine table created")
print("[PASS] Cell 2 completed")

# COMMAND ----------

def aggregate_windows(frame):
    return (
        frame.groupBy(F.window("event_time", "5 minutes"))
        .agg(
            F.count("*").alias("transaction_count"),
            F.sum("amount_pence").alias("total_amount_pence"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "transaction_count",
            "total_amount_pence",
        )
    )


def run_windows():
    aggregated = aggregate_windows(
        spark.readStream.table(VALID_TABLE)
        .withWatermark("event_time", "10 minutes")
    )

    query = (
        aggregated.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            f"{CHECKPOINT_ROOT}/windows",
        )
        .trigger(availableNow=True)
        .toTable(WINDOW_TABLE)
    )

    query.awaitTermination()
    assert query.exception() is None


run_windows()

initial_windows = spark.table(WINDOW_TABLE).count()

assert initial_windows == 0

# Advance the event-time watermark.
publish_events([6])

run_deduplication()
run_windows()

windows = spark.table(WINDOW_TABLE)

expected_windows = aggregate_windows(
    event_frame([0, 1, 2, 3, 4])
)

assert windows.count() == 3

assert expected_windows.exceptAll(windows).count() == 0
assert windows.exceptAll(expected_windows).count() == 0

finalized_records = windows.agg(
    F.sum("transaction_count")
).first()[0]

assert finalized_records == 5

display(windows.orderBy("window_start"))

print("Initially finalized windows:", initial_windows)
print("Finalized windows:", windows.count())
print("Finalized transactions:", finalized_records)
print("Transactions in open windows:", 1)

print("\n[PASS] Five-minute tumbling windows")
print("[PASS] Watermark advancement")
print("[PASS] Window-level financial aggregation")
print("[PASS] Cell 3 completed")


# COMMAND ----------

raw = spark.table(RAW_TABLE)
valid = spark.table(VALID_TABLE)

late = (
    spark.table(QUARANTINE_TABLE)
    .select(*valid.columns)
)

recovered = valid.unionByName(late)

create_test_table(
    recovered,
    RECOVERED_TABLE,
)

recovered = spark.table(RECOVERED_TABLE)
expected = event_frame(range(7))

assert raw.count() == 8
assert valid.count() == 6
assert late.count() == 1
assert recovered.count() == 7

missing = expected.exceptAll(recovered).count()
unexpected = recovered.exceptAll(expected).count()

duplicates = (
    recovered.count()
    - recovered.select("transaction_id").distinct().count()
)

expected_amount = expected.agg(
    F.sum("amount_pence")
).first()[0]

recovered_amount = recovered.agg(
    F.sum("amount_pence")
).first()[0]

financial_difference = recovered_amount - expected_amount

reconciled_windows = aggregate_windows(recovered)

late_window_recovered = reconciled_windows.filter(
    F.col("window_start")
    == F.to_timestamp(F.lit("2026-12-24 11:40:00"))
).count()

assert late_window_recovered == 1

before_replay = valid.count()
windows_before_replay = spark.table(WINDOW_TABLE).count()

run_deduplication()
run_windows()

replay_growth = (
    spark.table(VALID_TABLE).count() - before_replay
)

assert replay_growth == 0
assert spark.table(WINDOW_TABLE).count() == windows_before_replay
assert missing == unexpected == duplicates == 0
assert financial_difference == 0
assert bronze_version() == BASELINE_VERSION

result = {
    "phase": "13.6-13.10",
    "run_id": RUN_ID,
    "watermark_minutes": 10,
    "window_minutes": 5,
    "raw_records": raw.count(),
    "duplicate_records_removed": 1,
    "acceptable_late_events": 1,
    "expired_late_events": 1,
    "streaming_accepted_records": valid.count(),
    "quarantined_records": late.count(),
    "recovered_late_records": 1,
    "final_reconciled_records": recovered.count(),
    "finalized_streaming_windows": windows_before_replay,
    "finalized_streaming_records": finalized_records,
    "historical_late_window_recovered": True,
    "duplicate_primary_keys": duplicates,
    "missing_records": missing,
    "unexpected_records": unexpected,
    "replay_records_inserted": replay_growth,
    "expected_amount_pence": expected_amount,
    "actual_amount_pence": recovered_amount,
    "financial_difference_pence": financial_difference,
    "original_bronze_version_unchanged": True,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_13_stateful_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - STATEFUL STRUCTURED STREAMING")
print("=" * 60)

print(json.dumps(result, indent=2))
print("\nEvidence:", evidence_path)

print("[PASS] Stateful deduplication")
print("[PASS] Watermark validation")
print("[PASS] Late-event quarantine")
print("[PASS] Tumbling window aggregation")
print("[PASS] Controlled late-event recovery")
print("[PASS] Financial reconciliation")
print("[PASS] Phase 13.6-13.10 completed")

# COMMAND ----------
