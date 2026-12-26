# Databricks notebook source
import json
import time
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

# Run-specific configuration
RUN_ID = uuid4().hex

SOURCE_TABLE = "bankops.bronze.transactions"

TARGET_TABLE = (
    f"bankops.incidents.autoloader_test_{RUN_ID}"
)

LANDING_PATH = (
    f"/Volumes/bankops/bronze/landing/"
    f"autoloader_test/{RUN_ID}"
)

CHECKPOINT_PATH = (
    f"/Volumes/bankops/bronze/checkpoints/"
    f"autoloader_test/{RUN_ID}"
)

SCHEMA_PATH = (
    f"/Volumes/bankops/bronze/schema_registry/"
    f"autoloader_test/{RUN_ID}"
)

# Capture original Bronze version
BASELINE_VERSION = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

source = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
)

SOURCE_COUNT = source.count()
SOURCE_SCHEMA = source.schema

assert SOURCE_COUNT == 10000

# Create isolated directories
for directory in [
    LANDING_PATH,
    CHECKPOINT_PATH,
    SCHEMA_PATH
]:
    Path(directory).mkdir(
        parents=True,
        exist_ok=True
    )

# Create isolated Delta target
spark.sql(f"""
CREATE TABLE {TARGET_TABLE}
USING DELTA
AS SELECT *
FROM {SOURCE_TABLE}
WHERE 1 = 0
""").collect()

assert spark.table(TARGET_TABLE).count() == 0

print("=" * 60)
print("BANKOPS AI - AUTO LOADER INITIALIZATION")
print("=" * 60)

print("Run ID:", RUN_ID)
print("Source records:", SOURCE_COUNT)
print("Schema fields:", len(SOURCE_SCHEMA.fields))
print("Landing:", LANDING_PATH)
print("Checkpoint:", CHECKPOINT_PATH)
print("Target:", TARGET_TABLE)

print("[PASS] Isolated directories created")
print("[PASS] Transaction schema resolved")
print("[PASS] Empty Delta target created")
print("[PASS] Cell 1 completed")

# COMMAND ----------

from pyspark.sql.window import Window

# Deterministic batch allocation
window = Window.orderBy("transaction_id")

ranked = source.withColumn(
    "_row_number",
    F.row_number().over(window)
)

batch1 = (
    ranked.filter(F.col("_row_number") <= 4000)
    .drop("_row_number")
)

batch2 = (
    ranked.filter(
        (F.col("_row_number") > 4000)
        & (F.col("_row_number") <= 7500)
    )
    .drop("_row_number")
)

batch3 = (
    ranked.filter(F.col("_row_number") > 7500)
    .drop("_row_number")
)

assert batch1.count() == 4000
assert batch2.count() == 3500
assert batch3.count() == 2500

combined = (
    batch1.unionByName(batch2)
    .unionByName(batch3)
)

assert combined.count() == SOURCE_COUNT

assert (
    combined.select("transaction_id")
    .distinct().count() == SOURCE_COUNT
)

# Publish immutable JSON files
def publish_batch(batch, batch_name):
    records = batch.collect()

    path = Path(LANDING_PATH) / f"{batch_name}.json"

    assert not path.exists(), (
        f"File already exists: {path}"
    )

    payload = "\n".join(
        json.dumps(
            row.asDict(recursive=True),
            default=str
        )
        for row in records
    ) + "\n"

    with path.open("x", encoding="utf-8") as handle:
        handle.write(payload)

    assert path.exists()

    print(
        f"[PUBLISHED] {path.name}: "
        f"{len(records)} records"
    )

    return len(records)


# Publish only the first batch
published = publish_batch(batch1, "transactions_001")

assert published == 4000

files = sorted(
    path.name
    for path in Path(LANDING_PATH).glob("*.json")
)

assert files == ["transactions_001.json"]

print("Available files:", files)
print("Batch 2 waiting:", batch2.count())
print("Batch 3 waiting:", batch3.count())

print("[PASS] Batch allocation validated")
print("[PASS] Initial banking file published")
print("[PASS] Cell 2 completed")

# COMMAND ----------

def run_autoloader():
    started = time.perf_counter()

    before_count = spark.table(TARGET_TABLE).count()

    # Configure Auto Loader
    incoming = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option(
            "cloudFiles.schemaLocation",
            SCHEMA_PATH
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
        .load(LANDING_PATH)
    )

    # Bounded incremental streaming execution
    query = (
        incoming.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            CHECKPOINT_PATH
        )
        .trigger(availableNow=True)
        .toTable(TARGET_TABLE)
    )

    query.awaitTermination()

    assert query.exception() is None

    after_count = spark.table(TARGET_TABLE).count()

    result = {
        "records_before": before_count,
        "records_after": after_count,
        "records_ingested": after_count - before_count,
        "duration_seconds": round(
            time.perf_counter() - started,
            3
        )
    }

    print(json.dumps(result, indent=2))

    return result


# First Auto Loader execution
initial_result = run_autoloader()

assert initial_result["records_before"] == 0
assert initial_result["records_ingested"] == 4000
assert initial_result["records_after"] == 4000

target = spark.table(TARGET_TABLE)

assert target.select("transaction_id").distinct().count() == 4000

assert batch1.exceptAll(
    target.select(*batch1.columns)
).limit(1).count() == 0

assert target.select(*batch1.columns).exceptAll(
    batch1
).limit(1).count() == 0

print("[PASS] Auto Loader initial ingestion")
print("[PASS] First 4000 records reconciled")
print("[PASS] Zero duplicate transaction IDs")
print("[PASS] Cell 3 completed")

# COMMAND ----------

# Publish second banking file
publish_batch(batch2, "transactions_002")

second_result = run_autoloader()

assert second_result["records_before"] == 4000
assert second_result["records_ingested"] == 3500
assert second_result["records_after"] == 7500

print("[PASS] Second file automatically discovered")

# Publish third banking file
publish_batch(batch3, "transactions_003")

third_result = run_autoloader()

assert third_result["records_before"] == 7500
assert third_result["records_ingested"] == 2500
assert third_result["records_after"] == 10000

print("[PASS] Third file automatically discovered")

# Validate final target
target = spark.table(TARGET_TABLE)

assert target.count() == SOURCE_COUNT

duplicates = target.count() - (
    target.select("transaction_id").distinct().count()
)

assert duplicates == 0

print(json.dumps({
    "initial_ingestion": initial_result,
    "second_ingestion": second_result,
    "third_ingestion": third_result,
    "total_records": target.count(),
    "duplicate_primary_keys": duplicates
}, indent=2))

print("[PASS] Incremental file discovery")
print("[PASS] Persistent checkpoint reused")
print("[PASS] All 10000 transactions ingested")
print("[PASS] Cell 4 completed")

# COMMAND ----------

# Replay without publishing new files
replay_result = run_autoloader()

assert replay_result["records_ingested"] == 0
assert replay_result["records_after"] == SOURCE_COUNT

print("[PASS] Previously processed files skipped")

# Record-level reconciliation
target = spark.table(TARGET_TABLE).select(
    *source.columns
)

missing_records = source.exceptAll(target).count()
unexpected_records = target.exceptAll(source).count()

assert missing_records == 0
assert unexpected_records == 0

duplicates = target.count() - (
    target.select("transaction_id").distinct().count()
)

assert duplicates == 0

# Financial reconciliation
source_amount = source.agg(
    F.sum("amount_pence")
).first()[0]

target_amount = target.agg(
    F.sum("amount_pence")
).first()[0]

financial_difference = target_amount - source_amount

assert financial_difference == 0

# Check original Bronze protection
current_version = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

assert current_version == BASELINE_VERSION

# Validate persistent checkpoint
checkpoint_exists = Path(CHECKPOINT_PATH).exists()

checkpoint_entries = sorted(
    path.name
    for path in Path(CHECKPOINT_PATH).iterdir()
)

assert checkpoint_exists
assert len(checkpoint_entries) > 0

# Generate evidence
summary = {
    "phase": "10.1-10.5",
    "run_id": RUN_ID,
    "ingestion_strategy": "AUTO_LOADER_CLOUDFILES",
    "trigger": "AVAILABLE_NOW",
    "source_records": SOURCE_COUNT,
    "initial_ingestion_records": (
        initial_result["records_ingested"]
    ),
    "second_ingestion_records": (
        second_result["records_ingested"]
    ),
    "third_ingestion_records": (
        third_result["records_ingested"]
    ),
    "final_target_records": target.count(),
    "replay_records_ingested": (
        replay_result["records_ingested"]
    ),
    "duplicate_primary_keys": duplicates,
    "missing_records": missing_records,
    "unexpected_records": unexpected_records,
    "source_amount_pence": source_amount,
    "target_amount_pence": target_amount,
    "financial_difference_pence": financial_difference,
    "checkpoint_exists": checkpoint_exists,
    "checkpoint_entries": checkpoint_entries,
    "landing_path": LANDING_PATH,
    "checkpoint_path": CHECKPOINT_PATH,
    "schema_path": SCHEMA_PATH,
    "target_table": TARGET_TABLE,
    "source_table": SOURCE_TABLE,
    "baseline_version": BASELINE_VERSION,
    "original_bronze_version_unchanged": True,
    "source_target_equality": "PASS",
    "status": "PASS"
}

output = Path(
    "/Volumes/bankops/incidents/evidence/"
    f"phase_10_autoloader_{RUN_ID}.json"
)

if output.exists():
    assert json.loads(output.read_text()) == summary
else:
    with output.open("x", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)

print("=" * 60)
print("BANKOPS AI - AUTO LOADER VALIDATION")
print("=" * 60)

print(json.dumps(summary, indent=2))

print("\nEvidence:", output)

print("[PASS] Record-level reconciliation")
print("[PASS] Financial reconciliation")
print("[PASS] Persistent checkpoint validated")
print("[PASS] Replay protection validated")
print("[PASS] Original Bronze data unchanged")
print("[PASS] Phase 10.1-10.5 completed")


# COMMAND ----------
