# Databricks notebook source
import json
import uuid
from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex

SOURCE_TABLE = "bankops.bronze.transactions"

CDF_TABLE = f"bankops.incidents.delta_cdf_{RUN_ID}"
REPLICA_TABLE = f"bankops.incidents.cdf_replica_{RUN_ID}"
ARCHIVE_TABLE = f"bankops.incidents.cdf_archive_{RUN_ID}"

CHECKPOINT_PATH = (
    f"/Volumes/bankops/bronze/checkpoints/delta_cdf/{RUN_ID}"
)


def version(table_name):
    return (
        spark.sql(f"DESCRIBE HISTORY {table_name}")
        .agg(F.max("version"))
        .first()[0]
    )


def snapshot(table_name, table_version):
    return (
        spark.read.option("versionAsOf", table_version)
        .table(table_name)
    )


def create_table(frame, table_name):
    view = f"cdf_temp_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)

    spark.sql(f"""
        CREATE TABLE {table_name}
        USING DELTA
        AS SELECT * FROM {view}
    """).collect()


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
        .limit(120)
        .collect()
    )
]

assert len(ids) == 120
assert all(value.isalnum() for value in ids)

initial = source.filter(
    F.col("transaction_id").isin(ids[:100])
).select(*COLUMNS)

create_table(initial, CDF_TABLE)
create_table(initial, REPLICA_TABLE)

spark.sql(f"""
    ALTER TABLE {CDF_TABLE}
    SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""").collect()

CDF_BASE_VERSION = version(CDF_TABLE)

assert spark.table(CDF_TABLE).count() == 100
assert spark.table(REPLICA_TABLE).count() == 100

print("Initial source records:", 100)
print("Initial replica records:", 100)
print("CDF baseline version:", CDF_BASE_VERSION)
print("[PASS] Change Data Feed enabled")
print("[PASS] Downstream replica initialized")
print("[PASS] Cell 1 completed")

# COMMAND ----------

def sql_ids(values):
    return ", ".join(f"'{value}'" for value in values)


spark.sql(f"""
    UPDATE {CDF_TABLE}
    SET amount_pence = amount_pence + 100
    WHERE transaction_id IN ({sql_ids(ids[:10])})
""").collect()

UPDATE_VERSION = version(CDF_TABLE)

spark.sql(f"""
    DELETE FROM {CDF_TABLE}
    WHERE transaction_id IN ({sql_ids(ids[10:15])})
""").collect()

DELETE_VERSION = version(CDF_TABLE)

incoming = source.filter(
    F.col("transaction_id").isin(ids[100:120])
).select(*COLUMNS)

insert_view = f"cdf_insert_{RUN_ID}"
incoming.createOrReplaceTempView(insert_view)

spark.sql(f"""
    INSERT INTO {CDF_TABLE}
    SELECT * FROM {insert_view}
""").collect()

END_VERSION = version(CDF_TABLE)


def read_changes(start_version, end_version):
    return (
        spark.read
        .option("readChangeFeed", "true")
        .option("startingVersion", start_version)
        .option("endingVersion", end_version)
        .table(CDF_TABLE)
    )


changes = read_changes(
    CDF_BASE_VERSION + 1,
    END_VERSION,
)

change_counts = {
    row["_change_type"]: row["count"]
    for row in changes.groupBy("_change_type").count().collect()
}

assert change_counts == {
    "insert": 20,
    "delete": 5,
    "update_preimage": 10,
    "update_postimage": 10,
}

assert changes.count() == 45

assert spark.table(CDF_TABLE).count() == 115

display(
    changes.select(
        "transaction_id",
        "amount_pence",
        "_change_type",
        "_commit_version",
        "_commit_timestamp",
    ).orderBy("_commit_version", "transaction_id")
)

print(json.dumps(change_counts, indent=2))
print("Total change records:", changes.count())
print("[PASS] INSERT change extraction")
print("[PASS] DELETE change extraction")
print("[PASS] UPDATE preimage extraction")
print("[PASS] UPDATE postimage extraction")
print("[PASS] Cell 2 completed")

# COMMAND ----------

def run_cdf_archive():
    query = (
        spark.readStream
        .option("readChangeFeed", "true")
        .option("startingVersion", CDF_BASE_VERSION + 1)
        .table(CDF_TABLE)
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .toTable(ARCHIVE_TABLE)
    )

    query.awaitTermination()
    assert query.exception() is None

    return str(query.id)


query_id = run_cdf_archive()

archive = spark.table(ARCHIVE_TABLE)

assert archive.count() == 45
assert_equal(changes, archive.select(*changes.columns))

# Ignore update preimages when reconstructing current state.
applicable = archive.filter(
    F.col("_change_type").isin(
        "insert", "delete", "update_postimage"
    )
)

commit_versions = [
    row["_commit_version"]
    for row in (
        applicable.select("_commit_version")
        .distinct()
        .orderBy("_commit_version")
        .collect()
    )
]

assignments = ", ".join(
    f"t.`{column}` = s.`{column}`"
    for column in COLUMNS
)

column_names = ", ".join(
    f"`{column}`" for column in COLUMNS
)

source_values = ", ".join(
    f"s.`{column}`" for column in COLUMNS
)

for commit in commit_versions:
    batch = applicable.filter(
        F.col("_commit_version") == commit
    )

    assert (
        batch.select("transaction_id").distinct().count()
        == batch.count()
    )

    view = f"cdf_merge_{RUN_ID}"
    batch.createOrReplaceTempView(view)

    spark.sql(f"""
        MERGE INTO {REPLICA_TABLE} AS t
        USING {view} AS s
        ON t.transaction_id = s.transaction_id

        WHEN MATCHED AND s._change_type = 'delete'
        THEN DELETE

        WHEN MATCHED AND s._change_type = 'update_postimage'
        THEN UPDATE SET {assignments}

        WHEN NOT MATCHED AND s._change_type = 'insert'
        THEN INSERT ({column_names})
        VALUES ({source_values})
    """).collect()

    print(f"[PASS] Replicated source commit {commit}")

replica = spark.table(REPLICA_TABLE)

assert replica.count() == 115

assert_equal(
    snapshot(CDF_TABLE, END_VERSION).select(*COLUMNS),
    replica.select(*COLUMNS),
)

before_replay = spark.table(ARCHIVE_TABLE).count()

assert run_cdf_archive() == query_id

after_replay = spark.table(ARCHIVE_TABLE).count()

assert before_replay == after_replay == 45

print("Archived CDF records:", after_replay)
print("Replica transactions:", replica.count())
print("Replay records inserted:", after_replay - before_replay)

print("[PASS] Streaming CDF archival")
print("[PASS] Commit-ordered downstream replication")
print("[PASS] Persistent checkpoint replay protection")
print("[PASS] Cell 3 completed")

# COMMAND ----------

before_version = version(CDF_TABLE)

before_data = snapshot(CDF_TABLE, before_version)

before_detail = spark.sql(
    f"DESCRIBE DETAIL {CDF_TABLE}"
).first()

files_before = int(before_detail["numFiles"])
bytes_before = int(before_detail["sizeInBytes"])

start = perf_counter()

spark.sql(f"OPTIMIZE {CDF_TABLE}").collect()

optimization_seconds = round(
    perf_counter() - start,
    3,
)

after_version = version(CDF_TABLE)

after_detail = spark.sql(
    f"DESCRIBE DETAIL {CDF_TABLE}"
).first()

files_after = int(after_detail["numFiles"])
bytes_after = int(after_detail["sizeInBytes"])

optimized = spark.table(CDF_TABLE)

assert_equal(before_data, optimized)

assert optimized.count() == 115

# Compaction must not generate logical business changes.
optimization_changes = 0

if after_version > before_version:
    optimization_changes = read_changes(
        before_version + 1,
        after_version,
    ).count()

assert optimization_changes == 0

replica = spark.table(REPLICA_TABLE)

missing = optimized.exceptAll(replica).count()
unexpected = replica.exceptAll(optimized).count()

duplicates = (
    replica.count()
    - replica.select("transaction_id").distinct().count()
)

source_amount = optimized.agg(
    F.sum("amount_pence")
).first()[0]

replica_amount = replica.agg(
    F.sum("amount_pence")
).first()[0]

financial_difference = replica_amount - source_amount

assert missing == unexpected == duplicates == 0
assert financial_difference == 0
assert version(SOURCE_TABLE) == BRONZE_VERSION

result = {
    "phase": "15.6-15.10",
    "run_id": RUN_ID,
    "baseline_records": 100,
    "cdf_records": changes.count(),
    "change_type_counts": change_counts,
    "archived_change_records": after_replay,
    "replicated_commit_count": len(commit_versions),
    "source_records": optimized.count(),
    "replica_records": replica.count(),
    "replay_records_inserted": after_replay - before_replay,
    "optimization_executed": True,
    "optimization_seconds": optimization_seconds,
    "files_before_optimization": files_before,
    "files_after_optimization": files_after,
    "file_count_reduction": files_before - files_after,
    "bytes_before_optimization": bytes_before,
    "bytes_after_optimization": bytes_after,
    "optimization_business_changes": optimization_changes,
    "duplicate_primary_keys": duplicates,
    "missing_records": missing,
    "unexpected_records": unexpected,
    "source_amount_pence": source_amount,
    "replica_amount_pence": replica_amount,
    "financial_difference_pence": financial_difference,
    "original_bronze_version_unchanged": True,
    "cdf_table": CDF_TABLE,
    "replica_table": REPLICA_TABLE,
    "archive_table": ARCHIVE_TABLE,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_15_delta_cdf_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - DELTA CHANGE DATA FEED AND OPTIMIZATION")
print("=" * 60)

print(json.dumps(result, indent=2))
print("\nEvidence:", evidence_path)

print("[PASS] Change Data Feed extraction")
print("[PASS] Streaming archival")
print("[PASS] Downstream replication")
print("[PASS] Checkpoint replay protection")
print("[PASS] Delta OPTIMIZE")
print("[PASS] Optimization data integrity")
print("[PASS] Financial reconciliation")
print("[PASS] Phase 15.6-15.10 completed")

# COMMAND ----------
