# Databricks notebook source
import json
import uuid
from pathlib import Path

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex

SOURCE_TABLE = "bankops.bronze.transactions"
TARGET_TABLE = f"bankops.incidents.schema_inference_{RUN_ID}"

LANDING_PATH = (
    f"/Volumes/bankops/bronze/landing/schema_inference/{RUN_ID}"
)

CHECKPOINT_PATH = (
    f"/Volumes/bankops/bronze/checkpoints/schema_inference/{RUN_ID}"
)

SCHEMA_PATH = (
    f"/Volumes/bankops/bronze/schema_registry/schema_inference/{RUN_ID}"
)

EVIDENCE_PATH = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_12_schema_inference_{RUN_ID}.json"
)

BASELINE_VERSION = (
    spark.sql(f"DESCRIBE HISTORY {SOURCE_TABLE}")
    .agg(F.max("version").alias("version"))
    .first()["version"]
)

source = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
)

COLUMNS = source.columns

assert source.count() == 10000
assert len(COLUMNS) == 10

JSON_OPTIONS = {
    "ignoreNullFields": "false",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "timeZone": "UTC",
}

records = [
    json.loads(row["payload"])
    for row in (
        source.orderBy("transaction_id")
        .limit(120)
        .select(
            F.to_json(
                F.struct(*COLUMNS),
                JSON_OPTIONS,
            ).alias("payload")
        )
        .collect()
    )
]

assert len(records) == 120

initial_records = records[:100]
drift_records = records[100:]

Path(LANDING_PATH).mkdir(parents=True, exist_ok=False)


def publish_file(filename, payloads):
    path = Path(LANDING_PATH) / filename

    with path.open("x", encoding="utf-8") as file:
        for payload in payloads:
            file.write(json.dumps(payload) + "\n")

    print(f"[PASS] Published {filename}: {len(payloads)} records")


publish_file("batch_001.json", initial_records)

print("Run ID:", RUN_ID)
print("Bronze version:", BASELINE_VERSION)
print("Baseline records:", len(initial_records))
print("Schema drift records prepared:", len(drift_records))
print("[PASS] Cell 1 completed")

# COMMAND ----------

SCHEMA_HINTS = """
amount_pence BIGINT,
transaction_timestamp TIMESTAMP,
ingestion_timestamp TIMESTAMP
"""


def run_autoloader():
    incoming = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", SCHEMA_PATH)
        .option("cloudFiles.schemaHints", SCHEMA_HINTS)
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .option("mode", "FAILFAST")
        .option("timestampFormat", JSON_OPTIONS["timestampFormat"])
        .option("timeZone", "UTC")
        .load(LANDING_PATH)
    )

    inferred_schema = {
        field.name: field.dataType.simpleString()
        for field in incoming.schema.fields
    }

    query = (
        incoming.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .toTable(TARGET_TABLE)
    )

    query.awaitTermination()

    assert query.exception() is None

    return inferred_schema


initial_schema = run_autoloader()

expected_schema = {
    field.name: field.dataType.simpleString()
    for field in source.schema.fields
}

expected_schema["_rescued_data"] = "string"

assert initial_schema == expected_schema

target = spark.table(TARGET_TABLE)

assert target.count() == 100

assert (
    target.filter(F.col("_rescued_data").isNotNull()).count()
    == 0
)

schema_entries = dbutils.fs.ls(f"{SCHEMA_PATH}/_schemas")

assert len(schema_entries) > 0

target.printSchema()

print("Inferred fields:", len(initial_schema))
print("Initial target records:", target.count())
print("Tracked schema files:", len(schema_entries))

print("[PASS] Automatic schema inference")
print("[PASS] Banking schema hints")
print("[PASS] Persistent schema tracking")
print("[PASS] Cell 2 completed")

# COMMAND ----------

new_payloads = [
    {
        **record,
        "device_id": f"SIM-{record['transaction_id']}",
    }
    for record in drift_records
]

publish_file("batch_002.json", new_payloads)

second_schema = run_autoloader()

target = spark.table(TARGET_TABLE)

rescued = target.filter(
    F.col("_rescued_data").isNotNull()
)

recovered_devices = rescued.withColumn(
    "rescued_device_id",
    F.get_json_object("_rescued_data", "$.device_id"),
)

rescued_count = rescued.count()

invalid_devices = recovered_devices.filter(
    F.col("rescued_device_id").isNull()
    | (
        F.col("rescued_device_id")
        != F.concat(F.lit("SIM-"), F.col("transaction_id"))
    )
).count()

assert target.count() == 120
assert rescued_count == 20
assert invalid_devices == 0
assert second_schema == initial_schema
assert "device_id" not in target.columns

display(
    recovered_devices.select(
        "transaction_id",
        "amount_pence",
        "rescued_device_id",
        "_rescued_data",
    ).limit(10)
)

print("Total records:", target.count())
print("Rescued records:", rescued_count)
print("Invalid rescued values:", invalid_devices)

print("[PASS] Unexpected fields detected")
print("[PASS] Unexpected data preserved")
print("[PASS] Original schema protected")
print("[PASS] Cell 3 completed")

# COMMAND ----------

before_replay = spark.table(TARGET_TABLE).count()

replay_schema = run_autoloader()

target = spark.table(TARGET_TABLE)

after_replay = target.count()

record_ids = [record["transaction_id"] for record in records]

expected = source.filter(
    F.col("transaction_id").isin(record_ids)
).select(*COLUMNS)

actual = target.select(*COLUMNS)

missing_records = expected.exceptAll(actual).count()
unexpected_records = actual.exceptAll(expected).count()

duplicate_records = (
    actual.count()
    - actual.select("transaction_id").distinct().count()
)

expected_amount = expected.agg(
    F.sum("amount_pence")
).first()[0]

actual_amount = actual.agg(
    F.sum("amount_pence")
).first()[0]

financial_difference = actual_amount - expected_amount

current_version = (
    spark.sql(f"DESCRIBE HISTORY {SOURCE_TABLE}")
    .agg(F.max("version").alias("version"))
    .first()["version"]
)

assert replay_schema == initial_schema
assert before_replay == after_replay == 120
assert missing_records == 0
assert unexpected_records == 0
assert duplicate_records == 0
assert financial_difference == 0
assert current_version == BASELINE_VERSION

result = {
    "phase": "12.1-12.5",
    "run_id": RUN_ID,
    "initial_records": 100,
    "incoming_schema_drift_records": 20,
    "final_target_records": after_replay,
    "inferred_schema_fields": len(initial_schema),
    "schema_hints_validated": True,
    "rescued_records": rescued_count,
    "unexpected_fields_preserved": True,
    "unauthorized_columns_added": 0,
    "schema_unchanged": second_schema == initial_schema,
    "replay_records_inserted": after_replay - before_replay,
    "duplicate_primary_keys": duplicate_records,
    "missing_records": missing_records,
    "unexpected_records": unexpected_records,
    "expected_amount_pence": expected_amount,
    "actual_amount_pence": actual_amount,
    "financial_difference_pence": financial_difference,
    "original_bronze_version_unchanged": (
        current_version == BASELINE_VERSION
    ),
    "source_table": SOURCE_TABLE,
    "target_table": TARGET_TABLE,
    "landing_path": LANDING_PATH,
    "checkpoint_path": CHECKPOINT_PATH,
    "schema_path": SCHEMA_PATH,
    "status": "PASS",
}

with Path(EVIDENCE_PATH).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - AUTO LOADER SCHEMA INFERENCE")
print("=" * 60)

print(json.dumps(result, indent=2))

print("\nEvidence:", EVIDENCE_PATH)

print("[PASS] Automatic schema inference")
print("[PASS] Schema hints")
print("[PASS] Schema tracking")
print("[PASS] Rescued data preservation")
print("[PASS] Replay protection")
print("[PASS] Financial reconciliation")
print("[PASS] Original Bronze data unchanged")
print("[PASS] Phase 12.1-12.5 completed")

# COMMAND ----------
