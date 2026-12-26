# Databricks notebook source
import json

from pathlib import Path
from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

BATCH_ID = "20261225T085103_b414d159a1a9"

BATCH_PATH = Path(
    f"/Volumes/bankops/bronze/landing/development/{BATCH_ID}"
)

manifest = json.loads(
    (BATCH_PATH / "manifest.json").read_text()
)

metadata = json.loads(
    Path(
        "/Volumes/bankops/governance/contracts/"
        "resolved_schemas_v1.json"
    ).read_text()
)

results = []

for entry in manifest["files"]:
    entity = entry["entity"]
    table = f"bankops.bronze.{entity}"
    pk = metadata["entities"][entity]["primary_key"]

    target = spark.table(table)

    reader = (
        spark.read
        .schema(metadata["schemas"][entity])
        .option("mode", "FAILFAST")
    )

    path = str(BATCH_PATH / entry["relative_path"])

    if entry["format"] == "csv":
        source = (
            reader.option("header", True)
            .option("enforceSchema", False)
            .csv(path)
        )
    else:
        source = reader.json(path)

    metrics = target.agg(
        F.count("*").alias("records"),
        F.countDistinct(pk).alias("unique_keys")
    ).first()

    assert metrics["records"] == entry["record_count"]
    assert metrics["unique_keys"] == metrics["records"]

    target = target.select(*source.columns)

    assert source.exceptAll(target).limit(1).count() == 0
    assert target.exceptAll(source).limit(1).count() == 0

    results.append((
        entity,
        entry["record_count"],
        metrics["records"],
        metrics["records"] - metrics["unique_keys"],
        "PASS"
    ))

    print(f"[PASS] {entity}: {metrics['records']:,}")

assert len(results) == 8
assert sum(r[2] for r in results) == 23251

display(
    spark.createDataFrame(
        results,
        [
            "entity",
            "expected_records",
            "actual_records",
            "duplicate_keys",
            "status"
        ]
    )
)

print("[PASS] All eight Bronze tables reconciled")

# COMMAND ----------

audit = spark.table(
    "bankops.monitoring.ingestion_audit"
).filter(F.col("batch_id") == BATCH_ID)

registry = spark.table(
    "bankops.monitoring.ingestion_batch_registry"
).filter(
    (F.col("batch_id") == BATCH_ID)
    & (F.col("execution_mode") == "bootstrap_batch")
)

quarantine = spark.table(
    "bankops.quarantine.rejected_records"
).filter(F.col("batch_id") == BATCH_ID)

recovery = spark.table(
    "bankops.incidents.recovery_events"
)

# Validate completed ingestion registry.
assert registry.count() == 8
assert registry.select("entity").distinct().count() == 8
assert registry.select("fingerprint").distinct().count() == 1

assert registry.filter(
    F.col("status") != "COMPLETED"
).count() == 0

assert registry.agg(
    F.sum("expected_records")
).first()[0] == 23251

# Validate a complete audit simulation run.
audit_runs = (
    audit.filter(
        (F.col("status") == "SUCCESS")
        & F.col("dry_run")
    )
    .groupBy("run_id")
    .agg(
        F.count("*").alias("events"),
        F.countDistinct("entity").alias("entities"),
        F.sum("records_read").alias("records_read")
    )
    .filter(
        (F.col("events") == 8)
        & (F.col("entities") == 8)
        & (F.col("records_read") == 23251)
    )
)

assert audit_runs.count() >= 1

assert audit.filter(
    F.col("status") == "FAILED"
).count() >= 1

# Validate the confirmed quarantine experiment.
quarantine_run = quarantine.filter(
    F.col("run_id") ==
    "fd8a01bc-63d4-40f1-b2cb-e74d40b20b00"
)

assert quarantine_run.count() == 9

assert quarantine_run.select(
    "scenario"
).distinct().count() == 8

assert quarantine_run.select(
    "quarantine_id"
).distinct().count() == 9

assert quarantine_run.filter(
    (F.col("status") != "QUARANTINED")
    | (F.size("error_codes") == 0)
).count() == 0

# Identify a complete recovery experiment.
recovery_runs = (
    recovery.groupBy("run_id")
    .agg(
        F.collect_set("event_type").alias("event_types")
    )
)

required_events = [
    "INITIALIZATION",
    "INGESTION_FAILURE",
    "RECOVERY_INVESTIGATION",
    "RECOVERY_COMPLETED",
    "REPLAY_VALIDATION"
]

for event in required_events:
    recovery_runs = recovery_runs.filter(
        F.array_contains("event_types", event)
    )

assert recovery_runs.count() >= 1

print("[PASS] Audit lifecycle evidence")
print("[PASS] Completed batch registry")
print("[PASS] Quarantine evidence")
print("[PASS] Recovery lifecycle evidence")

display(recovery_runs)

# COMMAND ----------

transactions = spark.table(
    "bankops.bronze.transactions"
)

settlements = spark.table(
    "bankops.bronze.settlements"
)

transaction_amount = transactions.agg(
    F.sum("amount_pence")
).first()[0]

assert transaction_amount == 497476727

settlement_difference = settlements.filter(
    F.col("net_amount_pence") != (
        F.col("gross_amount_pence")
        - F.col("fee_pence")
    )
).count()

assert settlement_difference == 0

summary = {
    "phase": "8.10",
    "batch_id": BATCH_ID,
    "bronze_entities": len(results),
    "bronze_records": sum(r[2] for r in results),
    "duplicate_primary_keys": sum(r[3] for r in results),
    "source_target_mismatches": 0,
    "transaction_amount_pence": transaction_amount,
    "settlement_arithmetic_failures": settlement_difference,
    "completed_registry_entries": registry.count(),
    "audit_validation": "PASS",
    "quarantine_validation": "PASS",
    "recovery_evidence_validation": "PASS",
    "entity_results": [
        {
            "entity": r[0],
            "expected_records": r[1],
            "actual_records": r[2],
            "duplicate_keys": r[3],
            "status": r[4]
        }
        for r in results
    ],
    "status": "PASS"
}

output = Path(
    "/Volumes/bankops/incidents/evidence/"
    "phase_08_integration_results.json"
)

output.write_text(
    json.dumps(summary, indent=2),
    encoding="utf-8"
)

assert json.loads(output.read_text()) == summary

print("=" * 60)
print("BANKOPS AI - PHASE 8 INTEGRATION VALIDATION")
print("=" * 60)
print(json.dumps(summary, indent=2))
print("\nEvidence:", output)
print("[PASS] Phase 8 integration validation")

# COMMAND ----------

