# Databricks notebook source
import json
import time
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid4().hex

PREVIOUS_EVIDENCE = Path(
    "/Volumes/bankops/incidents/evidence/"
    "phase_10_autoloader_f296b28ea6da48c0a85d330dc6a0d7b7.json"
)

previous = json.loads(
    PREVIOUS_EVIDENCE.read_text()
)

assert previous["status"] == "PASS"

SOURCE_TABLE = previous["source_table"]
BASELINE_VERSION = previous["baseline_version"]

TARGET_TABLE = previous["target_table"]
LANDING_PATH = previous["landing_path"]
CHECKPOINT_PATH = previous["checkpoint_path"]
SCHEMA_PATH = previous["schema_path"]

source = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
)

SOURCE_SCHEMA = source.schema
SOURCE_COUNT = source.count()

assert SOURCE_COUNT == 10000
assert spark.table(TARGET_TABLE).count() == SOURCE_COUNT

assert Path(CHECKPOINT_PATH).exists()

def assert_equal(left, right):
    right = right.select(*left.columns)

    assert left.exceptAll(right).limit(1).count() == 0
    assert right.exceptAll(left).limit(1).count() == 0


assert_equal(source, spark.table(TARGET_TABLE))

print("Recovery run:", RUN_ID)
print("Previous run:", previous["run_id"])
print("Existing transactions:", SOURCE_COUNT)
print("Checkpoint:", CHECKPOINT_PATH)

print("[PASS] Previous ingestion context restored")
print("[PASS] Existing checkpoint located")
print("[PASS] Cell 1 completed")

# COMMAND ----------

def run_autoloader(
    landing_path,
    checkpoint_path,
    schema_path,
    target_table
):
    started = time.perf_counter()

    before_count = spark.table(target_table).count()

    incoming = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option(
            "cloudFiles.schemaLocation",
            schema_path
        )
        .option(
            "cloudFiles.schemaEvolutionMode",
            "none"
        )
        .option(
            "cloudFiles.includeExistingFiles",
            "true"
        )
        .option("mode", "FAILFAST")
        .option("timeZone", "UTC")
        .schema(SOURCE_SCHEMA)
        .load(landing_path)
    )

    query = (
        incoming.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            checkpoint_path
        )
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    query.awaitTermination()

    assert query.exception() is None

    after_count = spark.table(target_table).count()

    return {
        "records_before": before_count,
        "records_after": after_count,
        "records_ingested": after_count - before_count,
        "duration_seconds": round(
            time.perf_counter() - started, 3
        )
    }


restart_result = run_autoloader(
    LANDING_PATH,
    CHECKPOINT_PATH,
    SCHEMA_PATH,
    TARGET_TABLE
)

assert restart_result["records_before"] == 10000
assert restart_result["records_after"] == 10000
assert restart_result["records_ingested"] == 0

assert_equal(source, spark.table(TARGET_TABLE))

print(json.dumps(restart_result, indent=2))

print("[PASS] Auto Loader restarted successfully")
print("[PASS] Persistent checkpoint reused")
print("[PASS] Zero duplicate writes after restart")
print("[PASS] Cell 2 completed")

# COMMAND ----------

# Isolated duplicate-testing environment

TEST_LANDING = (
    f"/Volumes/bankops/bronze/landing/"
    f"autoloader_duplicates/{RUN_ID}"
)

TEST_CHECKPOINT = (
    f"/Volumes/bankops/bronze/checkpoints/"
    f"autoloader_duplicates/{RUN_ID}"
)

TEST_SCHEMA = (
    f"/Volumes/bankops/bronze/schema_registry/"
    f"autoloader_duplicates/{RUN_ID}"
)

RAW_TARGET = (
    f"bankops.incidents.autoloader_raw_{RUN_ID}"
)

PROTECTED_TARGET = (
    f"bankops.incidents.autoloader_protected_{RUN_ID}"
)

for directory in [
    TEST_LANDING,
    TEST_CHECKPOINT,
    TEST_SCHEMA
]:
    Path(directory).mkdir(
        parents=True,
        exist_ok=True
    )

for table in [RAW_TARGET, PROTECTED_TARGET]:
    spark.sql(f"""
        CREATE TABLE {table}
        USING DELTA
        AS SELECT *
        FROM {SOURCE_TABLE}
        VERSION AS OF {BASELINE_VERSION}
        WHERE 1 = 0
    """).collect()

# Generate original and duplicate batches

original_batch = (
    source.orderBy("transaction_id")
    .limit(1000)
)

duplicate_batch = (
    original_batch.orderBy("transaction_id")
    .limit(200)
)

assert original_batch.count() == 1000
assert duplicate_batch.count() == 200

def publish_file(batch, filename):
    records = batch.collect()

    path = Path(TEST_LANDING) / filename

    payload = "\n".join(
        json.dumps(
            row.asDict(recursive=True),
            default=str
        )
        for row in records
    ) + "\n"

    with path.open("x", encoding="utf-8") as handle:
        handle.write(payload)

    print(f"[PUBLISHED] {filename}: {len(records)}")


# Ingest original transactions

publish_file(
    original_batch,
    "original_transactions.json"
)

original_result = run_autoloader(
    TEST_LANDING,
    TEST_CHECKPOINT,
    TEST_SCHEMA,
    RAW_TARGET
)

assert original_result["records_ingested"] == 1000

# Resend transactions using a different filename

publish_file(
    duplicate_batch,
    "resent_transactions.json"
)

duplicate_result = run_autoloader(
    TEST_LANDING,
    TEST_CHECKPOINT,
    TEST_SCHEMA,
    RAW_TARGET
)

assert duplicate_result["records_ingested"] == 200

raw = spark.table(RAW_TARGET)

raw_count = raw.count()

unique_count = (
    raw.select("transaction_id")
    .distinct().count()
)

duplicate_count = raw_count - unique_count

assert raw_count == 1200
assert unique_count == 1000
assert duplicate_count == 200

print(json.dumps({
    "raw_records": raw_count,
    "unique_transactions": unique_count,
    "duplicate_business_records": duplicate_count
}, indent=2))

print("[DETECTED] 200 duplicate business records")
print("[PASS] File-level checkpoint limitation demonstrated")
print("[PASS] Cell 3 completed")

# COMMAND ----------

def protected_ingestion(batch):
    # Reject invalid business keys

    invalid_keys = batch.filter(
        F.col("transaction_id").isNull()
        | (F.trim(F.col("transaction_id")) == "")
    ).count()

    if invalid_keys > 0:
        raise ValueError("INVALID_TRANSACTION_KEY")

    # Remove identical records

    distinct_records = batch.dropDuplicates()

    # Detect different payloads sharing the same key

    conflicts = (
        distinct_records
        .groupBy("transaction_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if conflicts > 0:
        raise ValueError("CONFLICTING_TRANSACTION_PAYLOAD")

    existing = spark.table(PROTECTED_TARGET)

    # Reject conflicts against previously committed data

    matched = distinct_records.alias("s").join(
        existing.alias("t"),
        F.col("s.transaction_id")
        == F.col("t.transaction_id"),
        "inner"
    )

    payload_difference = F.lit(False)

    for column in distinct_records.columns:
        if column != "transaction_id":
            payload_difference = (
                payload_difference
                | ~F.col(f"s.{column}").eqNullSafe(
                    F.col(f"t.{column}")
                )
            )

    if matched.filter(payload_difference).count() > 0:
        raise ValueError("EXISTING_TRANSACTION_CONFLICT")

    before_count = existing.count()

    view = f"protected_{uuid4().hex}"

    distinct_records.createOrReplaceTempView(view)

    try:
        spark.sql(f"""
            MERGE INTO {PROTECTED_TARGET} t
            USING {view} s
            ON t.transaction_id = s.transaction_id

            WHEN NOT MATCHED THEN INSERT *
        """).collect()
    finally:
        spark.catalog.dropTempView(view)

    final_target = spark.table(PROTECTED_TARGET)

    after_count = final_target.count()

    assert (
        final_target.select("transaction_id")
        .distinct().count() == after_count
    )

    return {
        "incoming_records": batch.count(),
        "distinct_records": distinct_records.count(),
        "records_inserted": after_count - before_count,
        "target_records": after_count
    }


# Protect the target from duplicate transactions

protected_result = protected_ingestion(raw)

assert protected_result["incoming_records"] == 1200
assert protected_result["distinct_records"] == 1000
assert protected_result["records_inserted"] == 1000

assert_equal(
    original_batch,
    spark.table(PROTECTED_TARGET)
)

print("[PASS] 200 identical duplicates removed")

# Replay the same records

protected_replay = protected_ingestion(raw)

assert protected_replay["records_inserted"] == 0
assert protected_replay["target_records"] == 1000

print("[PASS] Business-level replay protection")

# Inject conflicting payload

conflicting_record = (
    original_batch.orderBy("transaction_id")
    .limit(1)
    .withColumn(
        "amount_pence",
        F.col("amount_pence") + 100
    )
)

version_before_conflict = spark.sql(
    f"DESCRIBE HISTORY {PROTECTED_TARGET}"
).select("version").first()[0]

conflicts_detected = 0

# Test 1: Conflicting records inside incoming batch

try:
    protected_ingestion(
        original_batch.unionByName(conflicting_record)
    )
except ValueError as error:
    assert str(error) == "CONFLICTING_TRANSACTION_PAYLOAD"
    conflicts_detected += 1
    print("[DETECTED] Incoming batch payload conflict")

# Test 2: Conflict against existing target

try:
    protected_ingestion(conflicting_record)
except ValueError as error:
    assert str(error) == "EXISTING_TRANSACTION_CONFLICT"
    conflicts_detected += 1
    print("[DETECTED] Existing target payload conflict")

assert conflicts_detected == 2

version_after_conflict = spark.sql(
    f"DESCRIBE HISTORY {PROTECTED_TARGET}"
).select("version").first()[0]

assert version_before_conflict == version_after_conflict

assert_equal(
    original_batch,
    spark.table(PROTECTED_TARGET)
)

print(json.dumps({
    "protected_ingestion": protected_result,
    "protected_replay": protected_replay,
    "conflict_scenarios_detected": conflicts_detected,
    "target_unchanged_during_conflicts": True
}, indent=2))

print("[PASS] Conflicting transactions blocked")
print("[PASS] Protected target unchanged")
print("[PASS] Cell 4 completed")

# COMMAND ----------

# Validate file-level replay

file_replay = run_autoloader(
    TEST_LANDING,
    TEST_CHECKPOINT,
    TEST_SCHEMA,
    RAW_TARGET
)

assert file_replay["records_ingested"] == 0
assert file_replay["records_after"] == 1200

# Validate protected business records

protected = spark.table(PROTECTED_TARGET)

protected_count = protected.count()

assert protected_count == 1000

protected_duplicates = protected_count - (
    protected.select("transaction_id")
    .distinct().count()
)

assert protected_duplicates == 0

assert_equal(original_batch, protected)

# Financial reconciliation

expected_amount = original_batch.agg(
    F.sum("amount_pence")
).first()[0]

raw_amount = spark.table(RAW_TARGET).agg(
    F.sum("amount_pence")
).first()[0]

protected_amount = protected.agg(
    F.sum("amount_pence")
).first()[0]

duplicate_amount = duplicate_batch.agg(
    F.sum("amount_pence")
).first()[0]

raw_overstatement = raw_amount - expected_amount

financial_difference = (
    protected_amount - expected_amount
)

assert raw_overstatement == duplicate_amount
assert financial_difference == 0

# Protect previous successful ingestion

assert spark.table(TARGET_TABLE).count() == 10000

assert_equal(source, spark.table(TARGET_TABLE))

# Protect original Bronze

current_bronze_version = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

assert current_bronze_version == BASELINE_VERSION

# Verify persistent checkpoint

checkpoint_entries = sorted(
    path.name
    for path in Path(TEST_CHECKPOINT).iterdir()
)

assert {"commits", "offsets", "metadata", "sources"}.issubset(
    checkpoint_entries
)

# Final evidence

summary = {
    "phase": "10.6-10.9",
    "run_id": RUN_ID,
    "previous_run_id": previous["run_id"],
    "checkpoint_restart": "PASS",
    "restart_records_ingested": (
        restart_result["records_ingested"]
    ),
    "restart_duration_seconds": (
        restart_result["duration_seconds"]
    ),
    "original_test_transactions": 1000,
    "resent_transactions": 200,
    "raw_target_records": 1200,
    "duplicate_business_records_detected": duplicate_count,
    "duplicate_business_records_removed": (
        protected_result["incoming_records"]
        - protected_result["distinct_records"]
    ),
    "protected_target_records": protected_count,
    "protected_duplicate_primary_keys": protected_duplicates,
    "file_replay_records_ingested": (
        file_replay["records_ingested"]
    ),
    "business_replay_records_inserted": (
        protected_replay["records_inserted"]
    ),
    "conflict_scenarios_detected": conflicts_detected,
    "conflict_target_unchanged": True,
    "expected_amount_pence": expected_amount,
    "raw_amount_pence": raw_amount,
    "raw_financial_overstatement_pence": raw_overstatement,
    "protected_amount_pence": protected_amount,
    "financial_difference_pence": financial_difference,
    "checkpoint_entries": checkpoint_entries,
    "previous_ingestion_unchanged": True,
    "original_bronze_version_unchanged": True,
    "source_target_equality": "PASS",
    "raw_target": RAW_TARGET,
    "protected_target": PROTECTED_TARGET,
    "checkpoint_path": TEST_CHECKPOINT,
    "status": "PASS"
}

output = Path(
    "/Volumes/bankops/incidents/evidence/"
    f"phase_10_recovery_{RUN_ID}.json"
)

if output.exists():
    assert json.loads(output.read_text()) == summary
else:
    with output.open("x", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)

assert json.loads(output.read_text()) == summary

print("=" * 60)
print("BANKOPS AI - AUTO LOADER RECOVERY VALIDATION")
print("=" * 60)

print(json.dumps(summary, indent=2))

print("\nEvidence:", output)

print("[PASS] Persistent checkpoint restart")
print("[PASS] File-level replay protection")
print("[PASS] Business-level duplicate protection")
print("[PASS] Conflicting payload detection")
print("[PASS] Financial reconciliation")
print("[PASS] Original Bronze data unchanged")
print("[PASS] Phase 10.6-10.9 completed")

# COMMAND ----------
