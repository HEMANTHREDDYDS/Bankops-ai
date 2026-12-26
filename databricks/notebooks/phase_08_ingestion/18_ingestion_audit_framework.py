# Databricks notebook source
import json
import time

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

AUDIT_TABLE = "bankops.monitoring.ingestion_audit"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
    audit_id STRING NOT NULL,
    run_id STRING NOT NULL,
    batch_id STRING NOT NULL,
    entity STRING NOT NULL,
    target_table STRING,
    execution_mode STRING,
    status STRING,
    expected_records BIGINT,
    records_read BIGINT,
    records_written BIGINT,
    records_rejected BIGINT,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    duration_seconds DOUBLE,
    error_code STRING,
    error_message STRING,
    attempt_number INT,
    dry_run BOOLEAN,
    created_at TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI ingestion execution audit'
""")

batch_path = Path(
    "/Volumes/bankops/bronze/landing/development/"
    "20261225T085103_b414d159a1a9"
)

manifest = json.loads(
    (batch_path / "manifest.json").read_text()
)

assert manifest["synthetic_only"] is True
assert manifest["quality_status"] == "PASS"
assert (batch_path / "_SUCCESS").is_file()

BATCH_ID = manifest["batch_id"]
RUN_ID = str(uuid4())

print("Audit table:", AUDIT_TABLE)
print("Batch ID:", BATCH_ID)
print("Run ID:", RUN_ID)

spark.table(AUDIT_TABLE).printSchema()

print("[PASS] Persistent audit table initialized")

# COMMAND ----------

audit_schema = spark.table(AUDIT_TABLE).schema


def persist_audit(record):
    view = f"audit_update_{uuid4().hex}"

    spark.createDataFrame(
        [record],
        schema=audit_schema
    ).createOrReplaceTempView(view)

    try:
        spark.sql(f"""
        MERGE INTO {AUDIT_TABLE} AS target
        USING {view} AS source
        ON target.audit_id = source.audit_id

        WHEN MATCHED
          AND target.status = 'STARTED'
          AND source.status IN ('SUCCESS', 'FAILED')
        THEN UPDATE SET *

        WHEN NOT MATCHED
        THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView(view)


def start_audit(entity, expected_records, run_id=RUN_ID):
    now = datetime.now(timezone.utc)

    record = {
        "audit_id": str(uuid4()),
        "run_id": run_id,
        "batch_id": BATCH_ID,
        "entity": entity,
        "target_table": f"bankops.bronze.{entity}",
        "execution_mode": "audit_simulation",
        "status": "STARTED",
        "expected_records": expected_records,
        "records_read": 0,
        "records_written": 0,
        "records_rejected": 0,
        "started_at": now,
        "completed_at": None,
        "duration_seconds": None,
        "error_code": None,
        "error_message": None,
        "attempt_number": 1,
        "dry_run": True,
        "created_at": now,
    }

    persist_audit(record)

    return record


def finish_audit(
    record,
    status,
    records_read=0,
    records_rejected=0,
    error_code=None,
    error_message=None,
):
    assert status in {"SUCCESS", "FAILED"}
    assert record["status"] == "STARTED"
    assert 0 <= records_rejected <= records_read

    now = datetime.now(timezone.utc)

    completed = {
        **record,
        "status": status,
        "records_read": records_read,
        "records_rejected": records_rejected,
        "completed_at": now,
        "duration_seconds": (
            now - record["started_at"]
        ).total_seconds(),
        "error_code": error_code,
        "error_message": error_message,
    }

    persist_audit(completed)

    return completed


print("[PASS] Audit persistence implemented")
print("[PASS] Audit lifecycle functions initialized")

# COMMAND ----------

metadata = json.loads(
    Path(
        "/Volumes/bankops/governance/contracts/"
        "resolved_schemas_v1.json"
    ).read_text()
)

for entry in manifest["files"]:
    entity = entry["entity"]

    audit = start_audit(
        entity,
        entry["record_count"]
    )

    records_read = 0

    try:
        path = (batch_path / entry["relative_path"]).resolve()

        assert path.is_relative_to(batch_path.resolve())

        reader = (
            spark.read
            .schema(metadata["schemas"][entity])
            .option("mode", "FAILFAST")
        )

        if entry["format"] == "csv":
            df = (
                reader
                .option("header", True)
                .option("enforceSchema", False)
                .csv(str(path))
            )
        elif entry["format"] == "jsonl":
            df = reader.json(str(path))
        else:
            raise ValueError("Unsupported source format")

        records_read = df.count()

        if records_read != entry["record_count"]:
            raise ValueError("Record count mismatch")

        finish_audit(
            audit,
            status="SUCCESS",
            records_read=records_read
        )

        print(f"[PASS] {entity}: {records_read:,} records")

    except Exception as error:
        finish_audit(
            audit,
            status="FAILED",
            records_read=records_read,
            error_code="SOURCE_VALIDATION_FAILED",
            error_message=type(error).__name__,
        )

        raise

current_run = spark.table(AUDIT_TABLE).filter(
    F.col("run_id") == RUN_ID
)

display(
    current_run.select(
        "entity",
        "status",
        "expected_records",
        "records_read",
        "records_written",
        "duration_seconds",
        "dry_run",
    ).orderBy("entity")
)

print("[PASS] Eight entity audit records persisted")

# COMMAND ----------

FAILURE_RUN_ID = str(uuid4())

failure = start_audit(
    entity="transactions",
    expected_records=10000,
    run_id=FAILURE_RUN_ID
)

failed_record = finish_audit(
    failure,
    status="FAILED",
    records_read=9999,
    error_code="RECORD_COUNT_MISMATCH",
    error_message="Expected 10000 records but received 9999"
)

# Replay the same terminal audit event.
persist_audit(failed_record)

failure_rows = spark.table(AUDIT_TABLE).filter(
    F.col("run_id") == FAILURE_RUN_ID
)

assert failure_rows.count() == 1

stored_failure = failure_rows.first()

assert stored_failure["status"] == "FAILED"
assert stored_failure["error_code"] == "RECORD_COUNT_MISMATCH"
assert stored_failure["records_written"] == 0

metrics = current_run.agg(
    F.count("*").alias("audit_records"),
    F.countDistinct("audit_id").alias("unique_audit_ids"),
    F.count(
        F.when(F.col("status") == "SUCCESS", 1)
    ).alias("successful_entities"),
    F.sum("expected_records").alias("expected_records"),
    F.sum("records_read").alias("records_read"),
    F.sum("records_written").alias("records_written"),
    F.min("duration_seconds").alias("minimum_duration"),
).first().asDict()

assert metrics["audit_records"] == 8
assert metrics["unique_audit_ids"] == 8
assert metrics["successful_entities"] == 8
assert metrics["expected_records"] == 23251
assert metrics["records_read"] == 23251
assert metrics["records_written"] == 0
assert metrics["minimum_duration"] >= 0

summary = {
    "phase": "8.5",
    "audit_table": AUDIT_TABLE,
    "successful_entities": metrics["successful_entities"],
    "source_records_read": metrics["records_read"],
    "successful_audit_records": metrics["audit_records"],
    "simulated_failure_records": failure_rows.count(),
    "duplicate_audit_records": 0,
    "audit_event_replay": "PASS",
    "failure_logging": "PASS",
    "bronze_records_written": 0,
    "status": "PASS",
}

display(
    failure_rows.select(
        "entity",
        "status",
        "expected_records",
        "records_read",
        "error_code",
        "error_message"
    )
)

print("=" * 60)
print("BANKOPS AI - INGESTION AUDIT FRAMEWORK")
print("=" * 60)
print(json.dumps(summary, indent=2))
print("[PASS] Phase 8.5 completed")

# COMMAND ----------

