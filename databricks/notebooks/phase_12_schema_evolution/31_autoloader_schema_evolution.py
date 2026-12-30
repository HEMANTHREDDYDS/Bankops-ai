# Databricks notebook source
import json
import uuid
from pathlib import Path

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex
SOURCE_TABLE = "bankops.bronze.transactions"

RAW_TABLE = f"bankops.incidents.schema_evolution_raw_{RUN_ID}"
PROTECTED_TABLE = f"bankops.incidents.schema_evolution_valid_{RUN_ID}"
QUARANTINE_TABLE = f"bankops.quarantine.schema_type_errors_{RUN_ID}"

LANDING_PATH = (
    f"/Volumes/bankops/bronze/landing/auto_evolution/{RUN_ID}"
)
CHECKPOINT_PATH = (
    f"/Volumes/bankops/bronze/checkpoints/auto_evolution/{RUN_ID}"
)
SCHEMA_PATH = (
    f"/Volumes/bankops/bronze/schema_registry/auto_evolution/{RUN_ID}"
)

def bronze_version():
    return (
        spark.sql(f"DESCRIBE HISTORY {SOURCE_TABLE}")
        .agg(F.max("version"))
        .first()[0]
    )

BASELINE_VERSION = bronze_version()

source = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
)

COLUMNS = source.columns

JSON_OPTIONS = {
    "ignoreNullFields": "false",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "timeZone": "UTC",
}

records = [
    json.loads(row["payload"])
    for row in (
        source.orderBy("transaction_id")
        .limit(130)
        .select(
            F.to_json(
                F.struct(*COLUMNS), JSON_OPTIONS
            ).alias("payload")
        )
        .collect()
    )
]

assert len(records) == 130

Path(LANDING_PATH).mkdir(parents=True, exist_ok=False)

def publish_file(filename, payloads):
    with (Path(LANDING_PATH) / filename).open(
        "x", encoding="utf-8"
    ) as file:
        for payload in payloads:
            file.write(json.dumps(payload) + "\n")

    print(f"[PASS] Published {filename}: {len(payloads)} records")


def run_loader():
    incoming = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", SCHEMA_PATH)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
        .option(
            "cloudFiles.schemaHints",
            "amount_pence BIGINT, "
            "transaction_timestamp TIMESTAMP, "
            "ingestion_timestamp TIMESTAMP",
        )
        .option("rescuedDataColumn", "_rescued_data")
        .option("mode", "FAILFAST")
        .option("timestampFormat", JSON_OPTIONS["timestampFormat"])
        .option("timeZone", "UTC")
        .load(LANDING_PATH)
    )

    query = (
        incoming.writeStream
        .format("delta")
        .outputMode("append")
        .option("mergeSchema", "true")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .toTable(RAW_TABLE)
    )

    query.awaitTermination()

    assert query.exception() is None


publish_file("batch_001.json", records[:100])

run_loader()

initial = spark.table(RAW_TABLE)
initial_fields = len(initial.columns)
initial_schema = dict(initial.dtypes)

assert initial.count() == 100
assert initial_fields == 11

print("Initial records:", initial.count())
print("Initial fields:", initial_fields)
print("[PASS] Cell 1 completed")

# COMMAND ----------

evolved_records = [
    {
        **record,
        "device_id": f"SIM-{record['transaction_id']}",
    }
    for record in records[100:120]
]

batch_path = Path(LANDING_PATH) / "batch_002.json"

# Avoid publishing the same file again.
if not batch_path.exists():
    publish_file("batch_002.json", evolved_records)
else:
    print("[PASS] Existing source file preserved")

print("Records before restart:", spark.table(RAW_TABLE).count())

# Restart using the existing checkpoint and schema location.
run_loader()

evolved = spark.table(RAW_TABLE)
evolved_schema = dict(evolved.dtypes)

historical_records = evolved.filter(
    F.col("device_id").isNull()
).count()

new_records = evolved.filter(
    F.col("device_id").isNotNull()
).count()

schema_entries = dbutils.fs.ls(f"{SCHEMA_PATH}/_schemas")

schema_change_detected = (
    len(schema_entries) >= 2
    and "device_id" in evolved_schema
    and "device_id" not in initial_schema
)

assert schema_change_detected
assert evolved.count() == 120
assert len(evolved.columns) == 12
assert historical_records == 100
assert new_records == 20
assert evolved_schema["device_id"] == "string"

assert all(
    evolved_schema[column] == data_type
    for column, data_type in initial_schema.items()
)

print("Original schema fields:", initial_fields)
print("Evolved schema fields:", len(evolved.columns))
print("Historical records preserved:", historical_records)
print("New records:", new_records)
print("Total records:", evolved.count())

print("\n[PASS] Automatic schema evolution")
print("[PASS] Checkpoint restart")
print("[PASS] Backward compatibility")
print("[PASS] Cell 2 completed")

# COMMAND ----------

corrupted_records = [
    {
        **record,
        "amount_pence": "INVALID_AMOUNT",
    }
    for record in records[120:130]
]

publish_file("batch_003_invalid.json", corrupted_records)

run_loader()

raw = spark.table(RAW_TABLE)

invalid = raw.filter(
    F.col("_rescued_data").isNotNull()
    | F.col("amount_pence").isNull()
)

valid = raw.filter(
    F.col("_rescued_data").isNull()
    & F.col("amount_pence").isNotNull()
)

assert raw.count() == 130
assert invalid.count() == 10
assert valid.count() == 120

assert (
    invalid.filter(
        F.get_json_object(
            "_rescued_data", "$.amount_pence"
        ) == "INVALID_AMOUNT"
    ).count()
    == 10
)

spark.sql(f"""
    CREATE TABLE {QUARANTINE_TABLE}
    USING DELTA
    AS
    SELECT *,
           'INVALID_AMOUNT_TYPE' AS rejection_reason
    FROM {RAW_TABLE}
    WHERE _rescued_data IS NOT NULL
       OR amount_pence IS NULL
""").collect()

assert spark.table(QUARANTINE_TABLE).count() == 10

print("[PASS] Invalid amount types detected")
print("[PASS] Invalid transactions quarantined")

# Recover using the trusted original synthetic source records.
publish_file("batch_004_corrected.json", records[120:130])

run_loader()

spark.sql(f"""
    CREATE TABLE {PROTECTED_TABLE}
    USING DELTA
    AS
    SELECT *
    FROM {RAW_TABLE}
    WHERE _rescued_data IS NULL
      AND amount_pence IS NOT NULL
""").collect()

assert spark.table(RAW_TABLE).count() == 140
assert spark.table(PROTECTED_TABLE).count() == 130

print("Raw records including rejected attempts:", 140)
print("Quarantined records:", 10)
print("Corrected transactions:", 10)
print("Protected records:", 130)

print("[PASS] Controlled recovery")
print("[PASS] Cell 3 completed")

# COMMAND ----------

before_replay = spark.table(RAW_TABLE).count()

run_loader()

after_replay = spark.table(RAW_TABLE).count()

protected = spark.table(PROTECTED_TABLE)

expected = source.filter(
    F.col("transaction_id").isin(
        [record["transaction_id"] for record in records]
    )
).select(*COLUMNS)

actual = protected.select(*COLUMNS)

missing = expected.exceptAll(actual).count()
unexpected = actual.exceptAll(expected).count()

duplicates = (
    actual.count()
    - actual.select("transaction_id").distinct().count()
)

expected_amount = expected.agg(
    F.sum("amount_pence")
).first()[0]

actual_amount = actual.agg(
    F.sum("amount_pence")
).first()[0]

difference = actual_amount - expected_amount

assert before_replay == after_replay == 140
assert protected.count() == 130
assert spark.table(QUARANTINE_TABLE).count() == 10
assert missing == unexpected == duplicates == 0
assert difference == 0
assert bronze_version() == BASELINE_VERSION

assert dict(protected.dtypes)["amount_pence"] == "bigint"

schema_versions = len(
    dbutils.fs.ls(f"{SCHEMA_PATH}/_schemas")
)

assert schema_versions >= 2

result = {
    "phase": "12.6-12.9",
    "run_id": RUN_ID,
    "schema_evolution_mode": "addNewColumns",
    "initial_schema_fields": initial_fields,
    "evolved_schema_fields": len(evolved_schema),
    "schema_change_detected": schema_change_detected,
    "schema_tracking_entries": schema_versions,
    "checkpoint_restart": "PASS",
    "historical_records_preserved": historical_records,
    "new_schema_records": new_records,
    "invalid_type_records_detected": 10,
    "quarantined_records": 10,
    "corrected_records": 10,
    "raw_records": after_replay,
    "protected_records": protected.count(),
    "replay_records_inserted": after_replay - before_replay,
    "duplicate_primary_keys": duplicates,
    "missing_records": missing,
    "unexpected_records": unexpected,
    "expected_amount_pence": expected_amount,
    "actual_amount_pence": actual_amount,
    "financial_difference_pence": difference,
    "original_bronze_version_unchanged": True,
    "raw_table": RAW_TABLE,
    "protected_table": PROTECTED_TABLE,
    "quarantine_table": QUARANTINE_TABLE,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_12_auto_evolution_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - AUTOMATIC SCHEMA EVOLUTION")
print("=" * 60)
print(json.dumps(result, indent=2))

print("\nEvidence:", evidence_path)
print("[PASS] Automatic schema evolution")
print("[PASS] Schema tracking")
print("[PASS] Checkpoint recovery")
print("[PASS] Type mismatch detection")
print("[PASS] Quarantine validation")
print("[PASS] Financial reconciliation")
print("[PASS] Original Bronze data unchanged")
print("[PASS] Phase 12.6-12.9 completed")

# COMMAND ----------
