# Databricks notebook source
import json

from pyspark.sql import functions as F

BASELINE = "816543770478744"
FAILURE = "975024233330858"
RECOVERY = "1115402413381929"

TABLE = "bankops.monitoring.workflow_task_audit"

audit = spark.table(TABLE).filter(
    F.col("workflow_run_id").isin(
        BASELINE, FAILURE, RECOVERY
    )
)

records = audit.collect()

actual = {
    (row["workflow_run_id"], row["stage"]): row.asDict()
    for row in records
}

stages = [
    "bronze_check",
    "silver_check",
    "gold_check",
    "finalize",
]

expected = {
    (run_id, stage): "PASS"
    for run_id in [BASELINE, RECOVERY]
    for stage in stages
}

expected.update({
    (FAILURE, "bronze_check"): "PASS",
    (FAILURE, "silver_check"): "FAIL",
    (FAILURE, "finalize"): "FAIL",
})

assert len(records) == len(actual) == len(expected)

assert {
    key: value["status"]
    for key, value in actual.items()
} == expected

assert (FAILURE, "gold_check") not in actual

failure_details = json.loads(
    actual[(FAILURE, "silver_check")]["details"]
)

assert "CONTROLLED_WORKFLOW_FAILURE" in failure_details["error"]

finalizer = json.loads(
    actual[(FAILURE, "finalize")]["details"]
)

assert finalizer["workflow_status"] == "FAIL"
assert finalizer["task_statuses"]["gold_check"] == "NOT_EXECUTED"

for run_id in [BASELINE, RECOVERY]:
    summary = json.loads(actual[(run_id, "finalize")]["details"])

    assert summary["workflow_status"] == "PASS"
    assert summary["passed_validation_tasks"] == 3

duplicates = (
    audit.groupBy("workflow_run_id", "stage").count()
    .filter(F.col("count") > 1).count()
)

assert duplicates == 0

result = {
    "phase": "19.11",
    "baseline_run_id": BASELINE,
    "failure_run_id": FAILURE,
    "recovery_run_id": RECOVERY,
    "validated_workflow_runs": 3,
    "audit_records": len(records),
    "successful_task_records": sum(
        row["status"] == "PASS" for row in records
    ),
    "failed_task_records": sum(
        row["status"] == "FAIL" for row in records
    ),
    "duplicate_audit_records": duplicates,
    "controlled_failure_verified": True,
    "downstream_execution_blocked": True,
    "recovery_audit_verified": True,
    "audit_table": TABLE,
    "status": "PASS",
}

path = (
    "/Volumes/bankops/incidents/evidence/"
    f"phase_19_workflow_audit_{RECOVERY}.json"
)

dbutils.fs.put(path, json.dumps(result, indent=2), True)

print("=" * 60)
print("BANKOPS AI - WORKFLOW AUDIT VALIDATION")
print("=" * 60)
print(json.dumps(result, indent=2))

display(audit.orderBy("workflow_run_id", "checked_at"))

print("[PASS] Persistent workflow audit")
print("[PASS] Controlled failure verified")
print("[PASS] Downstream execution protection")
print("[PASS] Recovery audit reconciliation")
print("[PASS] Duplicate audit protection")
print("[PASS] Phase 19 completed")

# COMMAND ----------
