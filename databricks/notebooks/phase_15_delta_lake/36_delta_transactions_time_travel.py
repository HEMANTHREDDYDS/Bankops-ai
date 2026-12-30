# Databricks notebook source
import json
import uuid
from pathlib import Path

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex

SOURCE_TABLE = "bankops.bronze.transactions"
TARGET_TABLE = f"bankops.incidents.delta_transactions_{RUN_ID}"


def version(table_name):
    return (
        spark.sql(f"DESCRIBE HISTORY {table_name}")
        .agg(F.max("version"))
        .first()[0]
    )


def snapshot(table_name, table_version):
    return (
        spark.read
        .option("versionAsOf", table_version)
        .table(table_name)
    )


def assert_equal(expected, actual):
    assert expected.exceptAll(actual).count() == 0
    assert actual.exceptAll(expected).count() == 0


BRONZE_VERSION = version(SOURCE_TABLE)

source = snapshot(SOURCE_TABLE, BRONZE_VERSION)

COLUMNS = source.columns

ids = [
    row["transaction_id"]
    for row in (
        source.select("transaction_id")
        .orderBy("transaction_id")
        .limit(122)
        .collect()
    )
]

assert len(ids) == 122
assert all(transaction_id.isalnum() for transaction_id in ids)

initial = source.filter(
    F.col("transaction_id").isin(ids[:100])
).select(*COLUMNS)

initial_view = f"delta_initial_{RUN_ID}"

initial.createOrReplaceTempView(initial_view)

spark.sql(f"""
    CREATE TABLE {TARGET_TABLE}
    USING DELTA
    AS SELECT * FROM {initial_view}
""").collect()

spark.sql(f"""
    ALTER TABLE {TARGET_TABLE}
    ADD CONSTRAINT positive_amount
    CHECK (amount_pence IS NOT NULL AND amount_pence > 0)
""").collect()

INITIAL_VERSION = version(TARGET_TABLE)

assert spark.table(TARGET_TABLE).count() == 100

print("Initial records:", 100)
print("Initial Delta version:", INITIAL_VERSION)

print("[PASS] Managed Delta table created")
print("[PASS] Positive amount constraint enabled")
print("[PASS] Cell 1 completed")

# COMMAND ----------

def sql_ids(values):
    return ", ".join(f"'{value}'" for value in values)


update_ids = ids[:10]
delete_ids = ids[10:15]
insert_ids = ids[100:120]

# UPDATE 10 transactions.
spark.sql(f"""
    UPDATE {TARGET_TABLE}
    SET amount_pence = amount_pence + 100
    WHERE transaction_id IN ({sql_ids(update_ids)})
""").collect()

UPDATE_VERSION = version(TARGET_TABLE)

expected_updated = initial.withColumn(
    "amount_pence",
    F.when(
        F.col("transaction_id").isin(update_ids),
        F.col("amount_pence") + 100,
    ).otherwise(F.col("amount_pence")),
)

assert_equal(
    expected_updated,
    snapshot(TARGET_TABLE, UPDATE_VERSION),
)

# DELETE 5 transactions.
spark.sql(f"""
    DELETE FROM {TARGET_TABLE}
    WHERE transaction_id IN ({sql_ids(delete_ids)})
""").collect()

DELETE_VERSION = version(TARGET_TABLE)

expected_deleted = expected_updated.filter(
    ~F.col("transaction_id").isin(delete_ids)
)

assert_equal(
    expected_deleted,
    snapshot(TARGET_TABLE, DELETE_VERSION),
)

# INSERT 20 new transactions.
incoming = source.filter(
    F.col("transaction_id").isin(insert_ids)
).select(*COLUMNS)

insert_view = f"delta_insert_{RUN_ID}"

incoming.createOrReplaceTempView(insert_view)

spark.sql(f"""
    INSERT INTO {TARGET_TABLE}
    SELECT * FROM {insert_view}
""").collect()

INSERT_VERSION = version(TARGET_TABLE)

expected_modified = expected_deleted.unionByName(incoming)

assert_equal(
    expected_modified,
    snapshot(TARGET_TABLE, INSERT_VERSION),
)

assert spark.table(TARGET_TABLE).count() == 115

print("Initial version:", INITIAL_VERSION)
print("Update version:", UPDATE_VERSION)
print("Delete version:", DELETE_VERSION)
print("Insert version:", INSERT_VERSION)

print("Updated transactions:", 10)
print("Deleted transactions:", 5)
print("Inserted transactions:", 20)
print("Current transactions:", 115)

display(
    spark.sql(f"DESCRIBE HISTORY {TARGET_TABLE}")
    .select("version", "timestamp", "operation")
    .orderBy("version")
)

print("[PASS] UPDATE validation")
print("[PASS] DELETE validation")
print("[PASS] INSERT validation")
print("[PASS] Version-level reconciliation")
print("[PASS] Cell 2 completed")

# COMMAND ----------

def verify_blocked_write(frame, label, error_markers):
    view = f"delta_invalid_{uuid.uuid4().hex}"

    frame.createOrReplaceTempView(view)

    before_version = version(TARGET_TABLE)
    before = snapshot(TARGET_TABLE, before_version)

    try:
        spark.sql(f"""
            INSERT INTO {TARGET_TABLE}
            SELECT * FROM {view}
        """).collect()

    except Exception as error:
        message = str(error).upper()

        if not any(marker in message for marker in error_markers):
            raise

        print(f"[PASS] {label} blocked")

    else:
        raise AssertionError(f"{label} unexpectedly succeeded")

    assert version(TARGET_TABLE) == before_version

    assert_equal(
        before,
        spark.table(TARGET_TABLE),
    )

    print("[PASS] Target unchanged after failed write")


mixed_batch = (
    source.filter(
        F.col("transaction_id").isin(ids[120:122])
    )
    .withColumn(
        "amount_pence",
        F.when(
            F.col("transaction_id") == ids[121],
            F.lit(-1).cast("bigint"),
        ).otherwise(F.col("amount_pence")),
    )
    .select(*COLUMNS)
)

assert mixed_batch.count() == 2

verify_blocked_write(
    mixed_batch,
    "Invalid financial amount",
    [
        "VIOLATE_CONSTRAINT",
        "CHECK CONSTRAINT",
        "POSITIVE_AMOUNT",
    ],
)

# Introduce an incompatible column type.
invalid_schema = (
    source.filter(F.col("transaction_id") == ids[120])
    .withColumn(
        "amount_pence",
        F.struct(F.col("amount_pence").alias("value")),
    )
    .select(*COLUMNS)
)

verify_blocked_write(
    invalid_schema,
    "Incompatible amount schema",
    [
        "CANNOT_SAFELY_CAST",
        "INCOMPATIBLE_DATA_FOR_TABLE",
        "DATATYPE_MISMATCH",
        "CANNOT CAST",
        "CAST_INVALID_INPUT",
    ],
)

assert spark.table(TARGET_TABLE).count() == 115

assert spark.table(TARGET_TABLE).filter(
    F.col("transaction_id").isin(ids[120:122])
).count() == 0

print("\n[PASS] Atomic write rejection")
print("[PASS] Valid record not partially committed")
print("[PASS] Schema enforcement")
print("[PASS] Financial constraint protection")
print("[PASS] Cell 3 completed")

# COMMAND ----------

historical_initial = snapshot(TARGET_TABLE, INITIAL_VERSION)

historical_modified = snapshot(TARGET_TABLE, INSERT_VERSION)

assert historical_initial.count() == 100
assert historical_modified.count() == 115

assert_equal(initial, historical_initial)
assert_equal(expected_modified, historical_modified)

pre_restore_amount = historical_modified.agg(
    F.sum("amount_pence")
).first()[0]

# Restore only the isolated experimental table.
spark.sql(f"""
    RESTORE TABLE {TARGET_TABLE}
    TO VERSION AS OF {INITIAL_VERSION}
""").collect()

RESTORE_VERSION = version(TARGET_TABLE)

restored = spark.table(TARGET_TABLE)

assert RESTORE_VERSION > INSERT_VERSION
assert restored.count() == 100

assert_equal(initial, restored)

# Confirm the modified snapshot remains available through time travel.
assert_equal(
    expected_modified,
    snapshot(TARGET_TABLE, INSERT_VERSION),
)

expected_amount = initial.agg(
    F.sum("amount_pence")
).first()[0]

restored_amount = restored.agg(
    F.sum("amount_pence")
).first()[0]

financial_difference = restored_amount - expected_amount

duplicates = (
    restored.count()
    - restored.select("transaction_id").distinct().count()
)

assert financial_difference == 0
assert duplicates == 0
assert version(SOURCE_TABLE) == BRONZE_VERSION

history = spark.sql(f"DESCRIBE HISTORY {TARGET_TABLE}")

history_operations = {
    row["operation"]
    for row in history.select("operation").distinct().collect()
}

assert {"UPDATE", "DELETE", "RESTORE"}.issubset(
    history_operations
)

result = {
    "phase": "15.1-15.5",
    "run_id": RUN_ID,
    "initial_records": 100,
    "updated_records": 10,
    "deleted_records": 5,
    "inserted_records": 20,
    "pre_restore_records": 115,
    "initial_version": INITIAL_VERSION,
    "update_version": UPDATE_VERSION,
    "delete_version": DELETE_VERSION,
    "insert_version": INSERT_VERSION,
    "restore_version": RESTORE_VERSION,
    "failed_writes_blocked": 2,
    "partial_write_records": 0,
    "atomicity_validated": True,
    "schema_enforcement_validated": True,
    "financial_constraint_validated": True,
    "time_travel_validated": True,
    "historical_versions_preserved": True,
    "restored_records": restored.count(),
    "pre_restore_amount_pence": pre_restore_amount,
    "expected_amount_pence": expected_amount,
    "restored_amount_pence": restored_amount,
    "financial_difference_pence": financial_difference,
    "duplicate_primary_keys": duplicates,
    "original_bronze_version_unchanged": True,
    "target_table": TARGET_TABLE,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_15_delta_transactions_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - DELTA LAKE TRANSACTION MANAGEMENT")
print("=" * 60)

print(json.dumps(result, indent=2))
print("\nEvidence:", evidence_path)

display(
    history.select("version", "timestamp", "operation")
    .orderBy("version")
)

print("[PASS] Atomic transaction behavior")
print("[PASS] Schema enforcement")
print("[PASS] Financial constraints")
print("[PASS] Delta transaction history")
print("[PASS] Time travel")
print("[PASS] Controlled rollback")
print("[PASS] Financial reconciliation")
print("[PASS] Phase 15.1-15.5 completed")

# COMMAND ----------
