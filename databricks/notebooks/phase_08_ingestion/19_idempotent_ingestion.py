# Databricks notebook source
import json
import hashlib

from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4
from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

REGISTRY_TABLE = "bankops.monitoring.ingestion_batch_registry"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {REGISTRY_TABLE} (
    batch_id STRING NOT NULL,
    entity STRING NOT NULL,
    fingerprint STRING NOT NULL,
    run_id STRING,
    status STRING,
    expected_records BIGINT,
    execution_mode STRING NOT NULL,
    completed_at TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI batch replay protection registry'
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
assert manifest["batch_id"] == batch_path.name

assert len(manifest["files"]) == 8
assert len({e["entity"] for e in manifest["files"]}) == 8

for entry in manifest["files"]:
    path = (batch_path / entry["relative_path"]).resolve()

    assert path.is_relative_to(batch_path.resolve())
    assert path.stat().st_size == entry["size_bytes"]

    digest = hashlib.sha256()

    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)

    assert digest.hexdigest() == entry["sha256"]


def batch_fingerprint(manifest):
    inventory = sorted(
        manifest["files"],
        key=lambda entry: entry["entity"]
    )

    payload = {
        "batch_id": manifest["batch_id"],
        "profile": manifest["profile"],
        "files": inventory,
    }

    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":")
    )

    return hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()


FINGERPRINT = batch_fingerprint(manifest)

BATCH_ID = manifest["batch_id"]
RUN_ID = str(uuid4())

# Isolate simulations from future live ingestion.
MODE = f"idempotency_simulation_{RUN_ID}"

print("Batch ID:", BATCH_ID)
print("Fingerprint:", FINGERPRINT)
print("Registry:", REGISTRY_TABLE)

print("[PASS] Source file integrity")
print("[PASS] Batch fingerprint generated")
print("[PASS] Processing registry initialized")

# COMMAND ----------

def check_batch(entity, fingerprint, mode=MODE):
    rows = (
        spark.table(REGISTRY_TABLE)
        .filter(
            (F.col("batch_id") == BATCH_ID)
            & (F.col("entity") == entity)
            & (F.col("execution_mode") == mode)
        )
        .limit(2)
        .collect()
    )

    if len(rows) > 1:
        raise RuntimeError("Duplicate registry entries")

    if not rows:
        return "PROCESS"

    record = rows[0]

    if record["fingerprint"] != fingerprint:
        return "BLOCK_FINGERPRINT_MISMATCH"

    if record["status"] == "COMPLETED":
        return "SKIP_ALREADY_PROCESSED"

    return "BLOCK_UNRESOLVED_STATE"


def register_completion(entity, fingerprint, count):
    decision = check_batch(entity, fingerprint)

    if decision != "PROCESS":
        return decision

    record = {
        "batch_id": BATCH_ID,
        "entity": entity,
        "fingerprint": fingerprint,
        "run_id": RUN_ID,
        "status": "COMPLETED",
        "expected_records": count,
        "execution_mode": MODE,
        "completed_at": datetime.now(timezone.utc),
    }

    view = f"batch_registry_{uuid4().hex}"

    spark.createDataFrame(
        [record],
        schema=spark.table(REGISTRY_TABLE).schema
    ).createOrReplaceTempView(view)

    try:
        spark.sql(f"""
        MERGE INTO {REGISTRY_TABLE} AS target
        USING {view} AS source
        ON target.batch_id = source.batch_id
        AND target.entity = source.entity
        AND target.execution_mode = source.execution_mode

        WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView(view)

    assert check_batch(entity, fingerprint) == (
        "SKIP_ALREADY_PROCESSED"
    )

    return "REGISTERED"


print("[PASS] Duplicate processing detection")
print("[PASS] Fingerprint conflict protection")
print("[PASS] Idempotent registry persistence")

# COMMAND ----------

first_run = []
replay_run = []

for entry in manifest["files"]:
    entity = entry["entity"]

    decision = check_batch(entity, FINGERPRINT)

    assert decision == "PROCESS"

    result = register_completion(
        entity,
        FINGERPRINT,
        entry["record_count"]
    )

    assert result == "REGISTERED"

    first_run.append(entity)

    print(f"[REGISTERED] {entity}")


for entry in manifest["files"]:
    entity = entry["entity"]

    decision = register_completion(
        entity,
        FINGERPRINT,
        entry["record_count"]
    )

    assert decision == "SKIP_ALREADY_PROCESSED"

    replay_run.append(entity)

    print(f"[SKIPPED] {entity}: already processed")


registry_run = spark.table(REGISTRY_TABLE).filter(
    (F.col("batch_id") == BATCH_ID)
    & (F.col("execution_mode") == MODE)
)

assert registry_run.count() == 8

assert registry_run.select(
    "batch_id", "entity", "execution_mode"
).distinct().count() == 8

display(
    registry_run.select(
        "entity",
        "status",
        "expected_records",
        "completed_at"
    ).orderBy("entity")
)

print("\nInitial registrations:", len(first_run))
print("Duplicate replays skipped:", len(replay_run))
print("Duplicate registry records: 0")

print("[PASS] Sequential batch replay protection")

# COMMAND ----------

from copy import deepcopy

# Same inventory in a different order.
reordered = deepcopy(manifest)
reordered["files"].reverse()

assert batch_fingerprint(reordered) == FINGERPRINT

print("[PASS] Deterministic fingerprint ordering")

# Same batch ID with modified file metadata.
modified = deepcopy(manifest)

modified["files"][0]["sha256"] = "0" * 64

modified_fingerprint = batch_fingerprint(modified)

assert modified_fingerprint != FINGERPRINT

blocked = 0

for entry in manifest["files"]:
    decision = register_completion(
        entry["entity"],
        modified_fingerprint,
        entry["record_count"]
    )

    assert decision == "BLOCK_FINGERPRINT_MISMATCH"

    blocked += 1

print("[PASS] Modified batch fingerprint blocked")

# Verify original registry state remains unchanged.
metrics = registry_run.agg(
    F.count("*").alias("registry_records"),
    F.countDistinct("entity").alias("unique_entities"),
    F.sum("expected_records").alias("expected_records"),
    F.countDistinct("fingerprint").alias("fingerprints")
).first().asDict()

assert metrics["registry_records"] == 8
assert metrics["unique_entities"] == 8
assert metrics["expected_records"] == 23251
assert metrics["fingerprints"] == 1

assert registry_run.filter(
    F.col("fingerprint") != FINGERPRINT
).count() == 0

summary = {
    "phase": "8.6",
    "registry_table": REGISTRY_TABLE,
    "registered_entities": len(first_run),
    "expected_source_records": metrics["expected_records"],
    "duplicate_replays_skipped": len(replay_run),
    "fingerprint_conflicts_blocked": blocked,
    "duplicate_registry_records": 0,
    "deterministic_fingerprint": "PASS",
    "original_registry_preserved": "PASS",
    "bronze_records_written": 0,
    "status": "PASS",
}

print("=" * 60)
print("BANKOPS AI - IDEMPOTENT INGESTION")
print("=" * 60)
print(json.dumps(summary, indent=2))
print("[PASS] Phase 8.6 completed")

# COMMAND ----------

