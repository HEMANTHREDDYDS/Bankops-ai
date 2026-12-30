# Databricks notebook source
import json

from pyspark.sql import functions as F

RCA = "bankops.incidents.root_cause_analysis"
REGISTRY = "bankops.incidents.medallion_incident_registry"

RCA_RUN = "36b4fdff7e6044518876e1e3d0136b54"

def version(table):
    return spark.sql(
        f"DESCRIBE HISTORY {table} LIMIT 1"
    ).first()["version"]

versions = {
    RCA: version(RCA),
    REGISTRY: version(REGISTRY),
}

analysis = spark.sql(
    f"SELECT * FROM {RCA} VERSION AS OF {versions[RCA]}"
).filter(F.col("run_id") == RCA_RUN)

registry = spark.sql(
    f"SELECT * FROM {REGISTRY} VERSION AS OF {versions[REGISTRY]}"
).select(
    "incident_id",
    "expected_value",
    F.col("run_id").alias("detection_run_id"),
)

context = analysis.join(registry, "incident_id", "inner")

records = [
    row.asDict()
    for row in context.orderBy("incident_type").collect()
]

assert len(records) == 10
assert len({row["incident_id"] for row in records}) == 10

assert all(
    row["execution_policy"] == "RECOMMENDATION_ONLY"
    for row in records
)

assert all(
    row["origin"] in {
        "CONTROLLED_TEST",
        "SYNTHETIC_SLA",
        "SYNTHETIC_FRESHNESS",
        "QUALITY_MONITOR",
    }
    for row in records
)

result = {
    "phase": "21.1-21.2",
    "source_rca_run_id": RCA_RUN,
    "synthetic_only": True,
    "incident_count": len(records),
    "source_versions": versions,
    "incidents": records,
    "status": "PASS",
}

path = (
    "/Volumes/bankops/incidents/evidence/"
    f"phase_21_agent_context_{RCA_RUN}.json"
)

dbutils.fs.put(path, json.dumps(result, indent=2), True)

display(context.select(
    "incident_type",
    "severity",
    "root_cause_hypothesis",
    "recommended_action",
    "evidence_type",
))

print("Agent investigation records:", len(records))
print("Evidence:", path)
print("[PASS] Agent context exported")
print("[PASS] Synthetic-only policy validated")

# COMMAND ----------
