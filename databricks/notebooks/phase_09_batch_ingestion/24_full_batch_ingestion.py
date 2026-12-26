# Databricks notebook source
import json
import time
from uuid import uuid4

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid4().hex

SOURCE_TABLE = "bankops.bronze.customers"

TARGET_TABLE = (
    f"bankops.incidents.full_load_test_{RUN_ID}"
)

BASELINE_VERSION = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

source = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
)

SOURCE_COUNT = source.count()

assert SOURCE_COUNT == 1000

spark.sql(f"""
CREATE TABLE {TARGET_TABLE}
LIKE {SOURCE_TABLE}
USING DELTA
""")

def validate_snapshot(df, expected_count=None):
    metrics = df.agg(
        F.count("*").alias("records"),
        F.countDistinct("customer_id").alias("unique_keys"),
        *[
            F.count(F.when(F.col(c).isNull(), 1))
            .alias(f"null_{c}")
            for c in df.columns
        ]
    ).first().asDict()

    assert metrics["records"] > 0
    assert metrics["records"] == metrics["unique_keys"]

    assert all(
        metrics[f"null_{c}"] == 0
        for c in df.columns
    )

    if expected_count is not None:
        assert metrics["records"] == expected_count

    assert df.filter(
        F.trim("customer_id") == ""
    ).count() == 0

    return metrics["records"]


def assert_equal(left, right):
    right = right.select(*left.columns)

    assert left.exceptAll(right).limit(1).count() == 0
    assert right.exceptAll(left).limit(1).count() == 0


print("Source:", SOURCE_TABLE)
print("Sandbox:", TARGET_TABLE)
print("Source records:", SOURCE_COUNT)
print("Baseline version:", BASELINE_VERSION)

print("[PASS] Full-load sandbox initialized")

# COMMAND ----------

def full_load(df, expected_count):
    validate_snapshot(df, expected_count)

    view = f"full_snapshot_{uuid4().hex}"

    df.createOrReplaceTempView(view)

    started = time.perf_counter()

    try:
        spark.sql(f"""
            INSERT OVERWRITE TABLE {TARGET_TABLE}
            SELECT * FROM {view}
        """)
    finally:
        spark.catalog.dropTempView(view)

    target = spark.table(TARGET_TABLE)

    validate_snapshot(target, expected_count)
    assert_equal(df, target)

    return {
        "records_processed": expected_count,
        "target_records": target.count(),
        "duration_seconds": round(
            time.perf_counter() - started, 3
        ),
        "status": "PASS"
    }


initial_result = full_load(source, 1000)

print(json.dumps(initial_result, indent=2))

print("[PASS] Initial full snapshot published")

# COMMAND ----------

from pyspark.sql.window import Window

ranked = source.withColumn(
    "_row_number",
    F.row_number().over(
        Window.orderBy("customer_id")
    )
)

removed = ranked.filter(
    F.col("_row_number") <= 20
).drop("_row_number")

updated = (
    ranked.filter(
        F.col("_row_number").between(21, 120)
    )
    .withColumn(
        "risk_rating",
        F.when(
            F.col("risk_rating") == "HIGH",
            F.lit("MEDIUM")
        ).otherwise(F.lit("HIGH"))
    )
    .withColumn(
        "updated_at",
        F.col("updated_at") + F.expr("INTERVAL 1 DAY")
    )
    .drop("_row_number")
)

unchanged = ranked.filter(
    F.col("_row_number") > 120
).drop("_row_number")

new_customers = (
    ranked.filter(
        F.col("_row_number") <= 50
    )
    .withColumn(
        "customer_id",
        F.concat(
            F.lit("FULL_LOAD_NEW_"),
            F.lpad(
                F.col("_row_number").cast("string"),
                5,
                "0"
            )
        )
    )
    .withColumn(
        "email",
        F.concat(
            F.col("customer_id"),
            F.lit("@example.com")
        )
    )
    .drop("_row_number")
)

next_snapshot = (
    unchanged
    .unionByName(updated)
    .unionByName(new_customers)
)

assert removed.count() == 20
assert updated.count() == 100
assert unchanged.count() == 880
assert new_customers.count() == 50

assert validate_snapshot(next_snapshot, 1030) == 1030

print("Original records:", SOURCE_COUNT)
print("New customers:", new_customers.count())
print("Updated customers:", updated.count())
print("Removed customers:", removed.count())
print("Next snapshot:", next_snapshot.count())

print("[PASS] Source snapshot changes generated")

# COMMAND ----------

second_result = full_load(next_snapshot, 1030)

target = spark.table(TARGET_TABLE)

inserted_keys = target.join(
    source.select("customer_id"),
    "customer_id",
    "left_anti"
).count()

deleted_keys = source.join(
    target.select("customer_id"),
    "customer_id",
    "left_anti"
).count()

changed_records = (
    target.alias("t")
    .join(
        source.alias("s"),
        "customer_id",
        "inner"
    )
    .filter(
        F.col("t.risk_rating") != F.col("s.risk_rating")
    )
    .count()
)

assert inserted_keys == 50
assert deleted_keys == 20
assert changed_records == 100

# Capture target version before failure testing.
version_before = spark.sql(
    f"DESCRIBE HISTORY {TARGET_TABLE}"
).select("version").first()[0]

invalid_snapshots = {
    "DUPLICATE_CUSTOMER": (
        next_snapshot.unionByName(
            next_snapshot.limit(1)
        )
    ),
    "EMPTY_SNAPSHOT": next_snapshot.limit(0),
    "NULL_CUSTOMER_ID": next_snapshot.withColumn(
        "customer_id",
        F.lit(None).cast("string")
    ),
    "INCOMPLETE_SNAPSHOT": next_snapshot.limit(900)
}

blocked_failures = []

for name, invalid_df in invalid_snapshots.items():
    try:
        full_load(invalid_df, 1030)
    except AssertionError:
        blocked_failures.append(name)
        print(f"[BLOCKED] {name}")
    else:
        raise RuntimeError(
            f"Invalid snapshot was accepted: {name}"
        )

version_after = spark.sql(
    f"DESCRIBE HISTORY {TARGET_TABLE}"
).select("version").first()[0]

assert len(blocked_failures) == 4
assert version_before == version_after

assert_equal(
    next_snapshot,
    spark.table(TARGET_TABLE)
)

print("\nNew customer keys:", inserted_keys)
print("Updated customers:", changed_records)
print("Removed customer keys:", deleted_keys)

print("[PASS] Full snapshot replacement")
print("[PASS] Four invalid snapshots blocked")
print("[PASS] Valid target version preserved")

# COMMAND ----------

replay_result = full_load(next_snapshot, 1030)

final_target = spark.table(TARGET_TABLE)

final_count = final_target.count()

duplicate_keys = final_count - (
    final_target.select("customer_id")
    .distinct()
    .count()
)

assert final_count == 1030
assert duplicate_keys == 0

assert_equal(next_snapshot, final_target)

# Independently verify the original Bronze version.
current_bronze_version = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

assert current_bronze_version == BASELINE_VERSION

assert_equal(
    source,
    spark.table(SOURCE_TABLE)
)

summary = {
    "phase": "9.1-9.4",
    "ingestion_strategy": "FULL_SNAPSHOT",
    "initial_source_records": SOURCE_COUNT,
    "initial_target_records": (
        initial_result["target_records"]
    ),
    "new_customers": inserted_keys,
    "updated_customers": changed_records,
    "removed_customers": deleted_keys,
    "unchanged_customers": 880,
    "second_snapshot_records": final_count,
    "full_reload_records_processed": (
        second_result["records_processed"]
    ),
    "initial_load_seconds": (
        initial_result["duration_seconds"]
    ),
    "second_load_seconds": (
        second_result["duration_seconds"]
    ),
    "replay_records_processed": (
        replay_result["records_processed"]
    ),
    "replay_net_record_growth": final_count - 1030,
    "duplicate_primary_keys": duplicate_keys,
    "invalid_snapshots_blocked": len(blocked_failures),
    "failed_snapshot_target_unchanged": (
        version_before == version_after
    ),
    "original_bronze_version_unchanged": (
        current_bronze_version == BASELINE_VERSION
    ),
    "source_target_equality": "PASS",
    "status": "PASS"
}

print("=" * 60)
print("BANKOPS AI - FULL BATCH INGESTION")
print("=" * 60)
print(json.dumps(summary, indent=2))

print("[PASS] Phase 9 full-load implementation completed")

# COMMAND ----------
