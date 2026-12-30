# Databricks notebook source
import json
import re

from pyspark.sql import functions as F

ROOT = "/Volumes/bankops/governance/contracts/recovery_plans"

files = [
    file for file in dbutils.fs.ls(ROOT)
    if file.name.startswith("recovery_plan_")
    and file.name.endswith(".json")
]

assert files, "Publish the recovery plan first"

latest = max(files, key=lambda file: (file.modificationTime, file.name))

plan = json.loads(dbutils.fs.head(latest.path, 1000000))

RUN_ID = plan["plan_id"]
TARGET = plan["target"]

assert re.fullmatch(r"[0-9a-f]{32}", RUN_ID)
assert f"bankops.incidents.recovery_{RUN_ID}" == TARGET
assert plan["synthetic_only"] is True
assert plan["approval_mode"] == "SIMULATED_APPROVAL"

expected_actions = {
    "DUPLICATE_TRANSACTION": "DEDUPLICATE_IDENTICAL",
    "MISSING_REQUIRED_AMOUNT": "RESTORE_TRUSTED_RECORD",
    "ORPHAN_ACCOUNT": "RESTORE_TRUSTED_REFERENCE",
    "SOURCE_VOLUME_MISMATCH": "REPLAY_MISSING_RECORDS",
    "FINANCIAL_RECONCILIATION_FAILURE": "RECONCILE_TRUSTED_SOURCE",
}

blocked_high_risk = 0

assert len(plan["controlled_plans"]) == 5

assert {
    item["incident_type"] for item in plan["controlled_plans"]
} == set(expected_actions)

for item in plan["controlled_plans"]:
    authorized = item["authorized"]

    assert authorized["target"] == TARGET
    assert authorized["decision"] == "AUTHORIZED_SIMULATION"
    assert authorized["origin"] == "CONTROLLED_TEST"
    assert authorized["action"] == expected_actions[item["incident_type"]]
    assert item["dry_run"]["decision"] == "DRY_RUN"

    if authorized["risk"] == "HIGH":
        assert item["unapproved"]["reason"] == "APPROVAL_REQUIRED"
        blocked_high_risk += 1

assert blocked_high_risk == 3

assert len(plan["manual_plans"]) == 5

assert all(
    item["decision"] == "RECOMMEND_ONLY"
    for item in plan["manual_plans"]
)

SOURCE = "bankops.silver.transactions"
ACCOUNTS = "bankops.silver.accounts"

def version(table):
    return spark.sql(
        f"DESCRIBE HISTORY {table} LIMIT 1"
    ).first()["version"]

versions = {
    table: version(table)
    for table in [SOURCE, ACCOUNTS]
}

trusted = spark.sql(
    f"SELECT * FROM {SOURCE} VERSION AS OF {versions[SOURCE]}"
).orderBy("transaction_id").limit(100)

accounts = spark.sql(
    f"SELECT * FROM {ACCOUNTS} VERSION AS OF {versions[ACCOUNTS]}"
)

assert trusted.count() == 100
assert trusted.select("transaction_id").distinct().count() == 100

print("Recovery target:", TARGET)
print("High-risk actions blocked without approval:", blocked_high_risk)
print("[PASS] Recovery authorization validated")

# COMMAND ----------

selected = [
    row["transaction_id"]
    for row in trusted.select("transaction_id")
    .orderBy("transaction_id").limit(5).collect()
]

condition = F.col("transaction_id") == selected[0]

def restore_records(corrupted, invalid_keys):
    keys = invalid_keys.select("transaction_id").distinct()

    return corrupted.join(
        keys, "transaction_id", "left_anti"
    ).unionByName(
        trusted.join(keys, "transaction_id", "left_semi")
    )

recoveries = []

# 1. Duplicate transaction recovery

duplicate = trusted.unionByName(trusted.filter(condition))
deduplicated = duplicate.dropDuplicates()

recoveries.append((
    "DUPLICATE_TRANSACTION",
    duplicate,
    deduplicated,
    duplicate.count() - deduplicated.count(),
))

# 2. Missing required amount recovery

missing = trusted.withColumn(
    "amount_pence",
    F.when(condition, F.lit(None).cast("long"))
    .otherwise(F.col("amount_pence")),
)

invalid = missing.filter(F.col("amount_pence").isNull())

recoveries.append((
    "MISSING_REQUIRED_AMOUNT",
    missing,
    restore_records(missing, invalid),
    invalid.count(),
))

# 3. Orphan account recovery

orphan = trusted.withColumn(
    "account_id",
    F.when(condition, F.lit("__INVALID_ACCOUNT__"))
    .otherwise(F.col("account_id")),
)

invalid = orphan.join(
    accounts.select("account_id"),
    "account_id", "left_anti",
)

recoveries.append((
    "ORPHAN_ACCOUNT",
    orphan,
    restore_records(orphan, invalid),
    invalid.count(),
))

# 4. Missing record recovery

incomplete = trusted.filter(
    ~F.col("transaction_id").isin(selected)
)

missing_keys = trusted.join(
    incomplete.select("transaction_id"),
    "transaction_id", "left_anti",
)

recoveries.append((
    "SOURCE_VOLUME_MISMATCH",
    incomplete,
    incomplete.unionByName(missing_keys),
    missing_keys.count(),
))

# 5. Financial reconciliation recovery

corrupted = trusted.withColumn(
    "amount_pence",
    F.when(condition, F.col("amount_pence") + 100)
    .otherwise(F.col("amount_pence")),
)

mismatches = corrupted.join(
    trusted.select(
        "transaction_id",
        F.col("amount_pence").alias("expected_amount"),
    ),
    "transaction_id",
).filter(
    F.col("amount_pence") != F.col("expected_amount")
)

recoveries.append((
    "FINANCIAL_RECONCILIATION_FAILURE",
    corrupted,
    restore_records(corrupted, mismatches),
    mismatches.count(),
))

print("[PASS] Five controlled recoveries prepared")

# COMMAND ----------

def amount(df):
    return df.agg(F.sum("amount_pence")).first()[0]

expected_amount = amount(trusted)

expected_affected = {
    "DUPLICATE_TRANSACTION": 1,
    "MISSING_REQUIRED_AMOUNT": 1,
    "ORPHAN_ACCOUNT": 1,
    "SOURCE_VOLUME_MISMATCH": 5,
    "FINANCIAL_RECONCILIATION_FAILURE": 1,
}

results = []
combined = None

for scenario, corrupted, recovered, affected in recoveries:
    assert affected == expected_affected[scenario]
    assert corrupted.exceptAll(trusted).count() or trusted.exceptAll(corrupted).count()

    assert recovered.count() == 100
    assert recovered.select("transaction_id").distinct().count() == 100

    assert recovered.exceptAll(trusted).count() == 0
    assert trusted.exceptAll(recovered).count() == 0

    difference = amount(recovered) - expected_amount
    assert difference == 0

    results.append({
        "scenario": scenario,
        "affected_records": affected,
        "corrupted_records": corrupted.count(),
        "recovered_records": recovered.count(),
        "financial_difference_pence": difference,
        "status": "PASS",
    })

    tagged = recovered.withColumn("recovery_scenario", F.lit(scenario))

    combined = (
        tagged if combined is None
        else combined.unionByName(tagged)
    )

    print(f"[PASS] {scenario}")

combined.createOrReplaceTempView("incoming_recovered_records")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET}
USING DELTA
AS SELECT * FROM incoming_recovered_records WHERE 1 = 0
""").collect()

def publish():
    spark.sql(f"""
        MERGE INTO {TARGET} AS target
        USING incoming_recovered_records AS source
        ON target.transaction_id = source.transaction_id
        AND target.recovery_scenario = source.recovery_scenario
        WHEN NOT MATCHED THEN INSERT *
    """).collect()

publish()
before_replay = spark.table(TARGET).count()

publish()
after_replay = spark.table(TARGET).count()

assert before_replay == after_replay == 500

saved = spark.table(TARGET)

assert saved.exceptAll(combined).count() == 0
assert combined.exceptAll(saved).count() == 0

duplicates = (
    saved.groupBy("recovery_scenario", "transaction_id").count()
    .filter(F.col("count") > 1).count()
)

assert duplicates == 0

print("[PASS] All recovered datasets published")
print("[PASS] Recovery replay protection")

# COMMAND ----------

unchanged = all(
    version(table) == versions[table]
    for table in versions
)

assert unchanged

result = {
    "phase": "20.6-20.10",
    "run_id": RUN_ID,
    "approval_mode": "SIMULATED_APPROVAL",
    "recovery_scenarios": len(results),
    "successful_recoveries": sum(
        row["status"] == "PASS" for row in results
    ),
    "recovery_success_rate_percent": 100.0,
    "high_risk_actions_blocked_without_approval": blocked_high_risk,
    "manual_recommendations_not_executed": len(plan["manual_plans"]),
    "total_affected_records": sum(
        row["affected_records"] for row in results
    ),
    "total_recovered_records": after_replay,
    "duplicate_recovered_records": duplicates,
    "replay_records_inserted": after_replay - before_replay,
    "financial_difference_pence": sum(
        row["financial_difference_pence"] for row in results
    ),
    "original_source_versions_unchanged": unchanged,
    "recovery_target": TARGET,
    "scenario_results": results,
    "status": "PASS",
}

path = (
    "/Volumes/bankops/incidents/evidence/"
    f"phase_20_recovery_{RUN_ID}.json"
)

dbutils.fs.put(path, json.dumps(result, indent=2), True)

print("=" * 60)
print("BANKOPS AI - CONTROLLED RUNBOOK EXECUTION")
print("=" * 60)
print(json.dumps(result, indent=2))

display(spark.createDataFrame(results))

print("[PASS] Recovery authorization")
print("[PASS] High-risk approval protection")
print("[PASS] Five controlled recovery scenarios")
print("[PASS] Record-level reconciliation")
print("[PASS] Financial reconciliation")
print("[PASS] Recovery replay protection")
print("[PASS] Original source tables preserved")
print("[PASS] Phase 20 completed")

# COMMAND ----------
