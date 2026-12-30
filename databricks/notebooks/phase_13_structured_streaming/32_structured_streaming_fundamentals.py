# Databricks notebook source
import json
import uuid
from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex

SOURCE_TABLE = "bankops.bronze.transactions"
TARGET_TABLE = f"bankops.incidents.streaming_transactions_{RUN_ID}"

LANDING_PATH = (
    f"/Volumes/bankops/bronze/landing/structured_streaming/{RUN_ID}"
)

CHECKPOINT_PATH = (
    f"/Volumes/bankops/bronze/checkpoints/structured_streaming/{RUN_ID}"
)

SCHEMA_PATH = (
    f"/Volumes/bankops/bronze/schema_registry/structured_streaming/{RUN_ID}"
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
        .limit(350)
        .select(
            F.to_json(
                F.struct(*COLUMNS),
                JSON_OPTIONS,
            ).alias("payload")
        )
        .collect()
    )
]

assert len(records) == 350

Path(LANDING_PATH).mkdir(parents=True, exist_ok=False)


def publish_file(filename, payloads):
    with (Path(LANDING_PATH) / filename).open(
        "x", encoding="utf-8"
    ) as file:
        for payload in payloads:
            file.write(json.dumps(payload) + "\n")

    print(f"[PASS] Published {filename}: {len(payloads)} records")


for index in range(3):
    publish_file(
        f"batch_{index + 1:03d}.json",
        records[index * 100:(index + 1) * 100],
    )

print("Initial streaming records:", 300)
print("Future incoming records:", 50)
print("[PASS] Cell 1 completed")

# COMMAND ----------

def run_stream(recover_initial=False):
    start = perf_counter()

    if spark.catalog.tableExists(TARGET_TABLE):
        previous_version = (
            spark.sql(f"DESCRIBE HISTORY {TARGET_TABLE}")
            .agg(F.max("version"))
            .first()[0]
        )
    else:
        previous_version = -1

    incoming = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", SCHEMA_PATH)
        .option("cloudFiles.schemaEvolutionMode", "none")
        .option("cloudFiles.maxFilesPerTrigger", 1)
        .option("mode", "FAILFAST")
        .option("timestampFormat", JSON_OPTIONS["timestampFormat"])
        .option("timeZone", "UTC")
        .schema(source.schema)
        .load(LANDING_PATH)
    )

    transformed = (
        incoming
        .withColumn("processing_timestamp", F.current_timestamp())
        .withColumn(
            "ingestion_delay_seconds",
            F.unix_timestamp("ingestion_timestamp")
            - F.unix_timestamp("transaction_timestamp"),
        )
        .withColumn(
            "amount_category",
            F.when(F.col("amount_pence") >= 100000, "HIGH")
            .when(F.col("amount_pence") >= 10000, "MEDIUM")
            .otherwise("LOW"),
        )
        .withColumn(
            "successful_amount_pence",
            F.when(
                F.col("status") == "SUCCESS",
                F.col("amount_pence"),
            ).otherwise(F.lit(0)),
        )
    )

    assert transformed.isStreaming

    query = (
        transformed.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .toTable(TARGET_TABLE)
    )

    query.awaitTermination()

    assert query.exception() is None

    cutoff = -1 if recover_initial else previous_version

    history = (
        spark.sql(f"DESCRIBE HISTORY {TARGET_TABLE}")
        .filter(
            (F.col("version") > cutoff)
            & (F.col("operation") == "STREAMING UPDATE")
        )
        .orderBy("version")
        .collect()
    )

    progress = []

    for row in history:
        metrics = row["operationMetrics"] or {}
        parameters = row["operationParameters"] or {}

        rows = int(metrics.get("numOutputRows") or 0)

        if rows > 0:
            progress.append({
                "batch_id": parameters.get("epochId"),
                "delta_version": row["version"],
                "input_records": rows,
            })

    return {
        "query_id": str(query.id),
        "run_id": str(query.runId),
        "duration_seconds": round(perf_counter() - start, 3),
        "metrics_source": "DELTA_HISTORY",
        "recovered_initial_metrics": recover_initial,
        "micro_batches": progress,
        "input_records": sum(
            batch["input_records"] for batch in progress
        ),
    }


initial_run = run_stream(recover_initial=True)

assert spark.table(TARGET_TABLE).count() == 300
assert initial_run["input_records"] == 300
assert len(initial_run["micro_batches"]) == 3

print(json.dumps(initial_run, indent=2))

print("\n[PASS] Streaming transformations")
print("[PASS] Committed micro-batch metrics recovered")
print("[PASS] Three micro-batches processed")
print("[PASS] Cell 2 completed")

# COMMAND ----------

publish_file("batch_004.json", records[300:350])

incremental_run = run_stream()

target = spark.table(TARGET_TABLE)

assert target.count() == 350
assert incremental_run["input_records"] == 50

assert (
    initial_run["query_id"]
    == incremental_run["query_id"]
)

assert (
    initial_run["run_id"]
    != incremental_run["run_id"]
)

invalid_latency = target.filter(
    (F.col("ingestion_delay_seconds") < 0)
    | F.col("ingestion_delay_seconds").isNull()
).count()

missing_processing_time = target.filter(
    F.col("processing_timestamp").isNull()
).count()

assert invalid_latency == 0
assert missing_processing_time == 0

monitoring = (
    target.groupBy("status")
    .agg(
        F.count("*").alias("transactions"),
        F.sum("amount_pence").alias("total_amount_pence"),
        F.avg("ingestion_delay_seconds").alias("average_latency"),
    )
    .orderBy("status")
)

display(monitoring)

display(
    target.select(
        "transaction_id",
        "transaction_timestamp",
        "ingestion_timestamp",
        "processing_timestamp",
        "ingestion_delay_seconds",
        "amount_category",
    ).limit(10)
)

print("Previously processed records:", 300)
print("New records processed:", 50)
print("Total streaming records:", 350)
print("Invalid latency records:", invalid_latency)

print("[PASS] Incremental streaming")
print("[PASS] Persistent query identity")
print("[PASS] Event and processing time validation")
print("[PASS] Cell 3 completed")

# COMMAND ----------

before_replay = spark.table(TARGET_TABLE).count()

replay_run = run_stream()

target = spark.table(TARGET_TABLE)

expected = source.filter(
    F.col("transaction_id").isin(
        [record["transaction_id"] for record in records]
    )
).select(*COLUMNS)

actual = target.select(*COLUMNS)

duplicates = (
    actual.count()
    - actual.select("transaction_id").distinct().count()
)

missing = expected.exceptAll(actual).count()
unexpected = actual.exceptAll(expected).count()

expected_amount = expected.agg(
    F.sum("amount_pence")
).first()[0]

actual_amount = actual.agg(
    F.sum("amount_pence")
).first()[0]

difference = actual_amount - expected_amount

assert target.count() == before_replay == 350
assert replay_run["input_records"] == 0
assert duplicates == missing == unexpected == 0
assert difference == 0
assert bronze_version() == BASELINE_VERSION

result = {
    "phase": "13.1-13.5",
    "run_id": RUN_ID,
    "streaming_trigger": "AVAILABLE_NOW",
    "max_files_per_trigger": 1,
    "initial_records": 300,
    "incremental_records": 50,
    "final_target_records": target.count(),
    "total_nonempty_micro_batches": (
        len(initial_run["micro_batches"])
        + len(incremental_run["micro_batches"])
    ),
    "initial_run": initial_run,
    "incremental_run": incremental_run,
    "replay_run": replay_run,
    "invalid_latency_records": invalid_latency,
    "missing_processing_timestamps": missing_processing_time,
    "duplicate_primary_keys": duplicates,
    "missing_records": missing,
    "unexpected_records": unexpected,
    "expected_amount_pence": expected_amount,
    "actual_amount_pence": actual_amount,
    "financial_difference_pence": difference,
    "original_bronze_version_unchanged": True,
    "target_table": TARGET_TABLE,
    "checkpoint_path": CHECKPOINT_PATH,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_13_streaming_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - STRUCTURED STREAMING FUNDAMENTALS")
print("=" * 60)

print(json.dumps(result, indent=2))
print("\nEvidence:", evidence_path)

print("[PASS] Micro-batch processing")
print("[PASS] Streaming transformations")
print("[PASS] Event and processing time validation")
print("[PASS] Incremental ingestion")
print("[PASS] Checkpoint recovery")
print("[PASS] Replay protection")
print("[PASS] Financial reconciliation")
print("[PASS] Phase 13.1-13.5 completed")

# COMMAND ----------
