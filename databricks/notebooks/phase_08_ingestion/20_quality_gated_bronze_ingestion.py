# Databricks notebook source
import csv
import json
import hashlib

from pathlib import Path
from uuid import uuid4
from datetime import datetime, timezone
from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

BATCH_PATH = Path(
    "/Volumes/bankops/bronze/landing/development/"
    "20261225T085103_b414d159a1a9"
)

metadata = json.loads(
    Path(
        "/Volumes/bankops/governance/contracts/"
        "resolved_schemas_v1.json"
    ).read_text()
)

manifest = json.loads(
    (BATCH_PATH / "manifest.json").read_text()
)

contracts = metadata["entities"]

assert metadata["synthetic_only"] is True
assert manifest["synthetic_only"] is True
assert manifest["quality_status"] == "PASS"
assert manifest["batch_id"] == BATCH_PATH.name
assert manifest["profile"] == BATCH_PATH.parent.name
assert (BATCH_PATH / "_SUCCESS").is_file()

BATCH_ID = manifest["batch_id"]
RUN_ID = str(uuid4())

REGISTRY_TABLE = "bankops.monitoring.ingestion_batch_registry"
MODE = "bootstrap_batch"

ORDER = [
    "branches", "customers", "accounts",
    "customer_changes", "loans",
    "card_payments", "transactions", "settlements"
]

entries = {
    entry["entity"]: entry
    for entry in manifest["files"]
}

assert len(manifest["files"]) == len(entries) == 8
assert set(entries) == set(contracts) == set(ORDER)

assert sum(
    e["record_count"] for e in entries.values()
) == manifest["total_records"]

assert sum(
    e["size_bytes"] for e in entries.values()
) == manifest["total_bytes"]

fingerprint_payload = {
    "batch_id": BATCH_ID,
    "profile": manifest["profile"],
    "files": sorted(
        manifest["files"],
        key=lambda e: e["entity"]
    ),
}

FINGERPRINT = hashlib.sha256(
    json.dumps(
        fingerprint_payload,
        sort_keys=True,
        separators=(",", ":")
    ).encode()
).hexdigest()

schemas = {
    entity: spark.createDataFrame([], ddl).schema
    for entity, ddl in metadata["schemas"].items()
}

datasets = {}
used_paths = set()

for entity in ORDER:
    entry = entries[entity]
    relative = Path(entry["relative_path"])

    assert not relative.is_absolute()
    assert ".." not in relative.parts

    path = (BATCH_PATH / relative).resolve()

    assert path.is_relative_to(BATCH_PATH.resolve())
    assert path not in used_paths
    used_paths.add(path)

    assert path.stat().st_size == entry["size_bytes"]

    digest = hashlib.sha256()

    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)

    assert digest.hexdigest() == entry["sha256"]

    expected_fields = list(contracts[entity]["fields"])
    expected_format = contracts[entity]["format"]

    reader = (
        spark.read
        .schema(schemas[entity])
        .option("mode", "FAILFAST")
    )

    # Validate raw field names before Spark parsing.
    if entry["format"] == "csv":
        assert expected_format == "csv"

        with path.open(newline="", encoding="utf-8") as handle:
            rows = csv.reader(handle)
            assert next(rows) == expected_fields

            raw_count = 0

            for row in rows:
                assert len(row) == len(expected_fields)
                raw_count += 1

        df = (
            reader
            .option("header", True)
            .option("enforceSchema", False)
            .csv(str(path))
        )

    elif entry["format"] == "jsonl":
        assert expected_format == "json"

        raw_count = 0

        with path.open(encoding="utf-8") as handle:
            for line in handle:
                record = json.loads(line)

                assert isinstance(record, dict)
                assert set(record) == set(expected_fields)

                if entity == "customer_changes":
                    for field in ["before", "after"]:
                        nested = record[field]

                        if nested is not None:
                            assert isinstance(nested, dict)
                            assert set(nested) == set(
                                contracts["customers"]["fields"]
                            )

                raw_count += 1

        df = reader.json(str(path))

    else:
        raise ValueError("Unsupported file format")

    assert raw_count == entry["record_count"]

    datasets[entity] = df

    print(f"[PASS] {entity}: integrity and raw schema")

print("\n[PASS] All eight source files validated")
print("Batch fingerprint:", FINGERPRINT)

# COMMAND ----------

def require_zero(df, condition, message):
    if df.filter(condition).limit(1).count():
        raise ValueError(message)


def quality_gate(data):
    total_records = 0

    for entity in ORDER:
        df = data[entity]
        pk = contracts[entity]["primary_key"]

        required = [
            c for c in df.columns
            if c not in {"before", "after"}
        ]

        metrics = df.agg(
            F.count("*").alias("records"),
            F.countDistinct(pk).alias("unique_keys"),
            *[
                F.count(F.when(F.col(c).isNull(), 1))
                .alias(f"null_{c}")
                for c in required
            ]
        ).first().asDict()

        assert metrics["records"] == entries[entity]["record_count"]
        assert metrics["unique_keys"] == metrics["records"]

        assert all(
            metrics[f"null_{c}"] == 0
            for c in required
        ), f"Missing required values: {entity}"

        total_records += metrics["records"]

        for column, reference in contracts[entity].get(
            "foreign_keys", {}
        ).items():
            parent, parent_key = reference.split(".")

            orphans = df.join(
                data[parent].select(
                    F.col(parent_key).alias(column)
                ),
                on=column,
                how="left_anti"
            ).limit(1).count()

            assert orphans == 0, f"Orphan records: {entity}.{column}"

        print(f"[PASS] {entity}: {metrics['records']:,} records")

    for entity in ["transactions", "card_payments"]:
        require_zero(
            data[entity],
            (F.col("amount_pence") <= 0)
            | (F.col("currency") != "GBP"),
            f"Invalid financial values: {entity}"
        )

    require_zero(
        data["accounts"],
        (F.col("opening_balance_pence") < 0)
        | (F.col("currency") != "GBP"),
        "Invalid account balance or currency"
    )

    require_zero(
        data["loans"],
        (F.col("principal_pence") <= 0)
        | (F.col("outstanding_balance_pence") < 0)
        | (
            F.col("outstanding_balance_pence")
            > F.col("principal_pence")
        ),
        "Invalid loan balance"
    )

    require_zero(
        data["settlements"],
        (F.col("fee_pence") < 0)
        | (F.col("fee_pence") > F.col("gross_amount_pence"))
        | (
            F.col("net_amount_pence")
            != F.col("gross_amount_pence") - F.col("fee_pence")
        ),
        "Settlement reconciliation failed"
    )

    cdc = data["customer_changes"]

    valid_cdc = (
        (
            (F.col("operation") == "INSERT")
            & F.col("before").isNull()
            & F.col("after").isNotNull()
        )
        | (
            (F.col("operation") == "UPDATE")
            & F.col("before").isNotNull()
            & F.col("after").isNotNull()
        )
        | (
            (F.col("operation") == "DELETE")
            & F.col("before").isNotNull()
            & F.col("after").isNull()
        )
    )

    require_zero(
        cdc,
        (~valid_cdc) | (F.col("event_sequence") <= 0),
        "Invalid CDC event"
    )

    for column in ["before", "after"]:
        for field in contracts["customers"]["fields"]:
            require_zero(
                cdc,
                F.col(column).isNotNull()
                & F.col(f"{column}.{field}").isNull(),
                f"Invalid nested CDC field: {column}.{field}"
            )

    assert total_records == manifest["total_records"]

    return total_records


VALIDATED_RECORDS = quality_gate(datasets)
QUALITY_GATE_PASSED = True

print("\nValidated records:", VALIDATED_RECORDS)
print("[PASS] Bronze ingestion quality gate")

# COMMAND ----------

def signature(schema):
    return [
        (field.name, field.dataType.simpleString())
        for field in schema.fields
    ]


def registry_record(entity):
    rows = (
        spark.table(REGISTRY_TABLE)
        .filter(
            (F.col("batch_id") == BATCH_ID)
            & (F.col("entity") == entity)
            & (F.col("execution_mode") == MODE)
        )
        .limit(2)
        .collect()
    )

    assert len(rows) <= 1

    if rows:
        row = rows[0]

        assert row["fingerprint"] == FINGERPRINT
        assert row["status"] == "COMPLETED"
        assert row["expected_records"] == entries[entity]["record_count"]

        return row

    return None


def validate_target(entity, exact=False):
    source = datasets[entity]
    target = spark.table(f"bankops.bronze.{entity}")
    pk = contracts[entity]["primary_key"]

    assert signature(target.schema) == signature(source.schema)

    target = target.select(*source.columns)

    assert target.count() == target.select(pk).distinct().count()

    # Bootstrap targets must contain only identical source records.
    assert target.exceptAll(source).limit(1).count() == 0, (
        f"Unexpected or conflicting target records: {entity}"
    )

    if exact:
        assert source.exceptAll(target).limit(1).count() == 0
        assert target.count() == entries[entity]["record_count"]

    return target.count()


def register_completed(entity):
    if registry_record(entity) is not None:
        return

    record = {
        "batch_id": BATCH_ID,
        "entity": entity,
        "fingerprint": FINGERPRINT,
        "run_id": RUN_ID,
        "status": "COMPLETED",
        "expected_records": entries[entity]["record_count"],
        "execution_mode": MODE,
        "completed_at": datetime.now(timezone.utc),
    }

    view = f"registry_{uuid4().hex}"

    spark.createDataFrame(
        [record],
        spark.table(REGISTRY_TABLE).schema
    ).createOrReplaceTempView(view)

    try:
        spark.sql(f"""
            MERGE INTO {REGISTRY_TABLE} t
            USING {view} s
            ON t.batch_id = s.batch_id
            AND t.entity = s.entity
            AND t.execution_mode = s.execution_mode
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView(view)

    assert registry_record(entity) is not None


def ingest_entity(entity):
    assert QUALITY_GATE_PASSED

    before = validate_target(entity)

    if registry_record(entity) is not None:
        validate_target(entity, exact=True)

        return (entity, before, 0, before, "SKIPPED")

    pk = contracts[entity]["primary_key"]
    view = f"source_{uuid4().hex}"

    datasets[entity].createOrReplaceTempView(view)

    try:
        spark.sql(f"""
            MERGE INTO bankops.bronze.{entity} t
            USING {view} s
            ON t.`{pk}` = s.`{pk}`
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView(view)

    after = validate_target(entity, exact=True)

    register_completed(entity)

    return (entity, before, after - before, after, "COMPLETED")


# Preflight every target before writing to any target.
for entity in ORDER:
    registered = registry_record(entity)

    count = validate_target(
        entity,
        exact=registered is not None
    )

    print(f"[PASS] {entity}: existing records = {count}")

print("\n[PASS] All targets ready for safe ingestion")

# COMMAND ----------

ENABLE_BRONZE_WRITE = True

assert ENABLE_BRONZE_WRITE is True
assert QUALITY_GATE_PASSED is True
assert VALIDATED_RECORDS == 23251

ingestion_results = []

for entity in ORDER:
    result = ingest_entity(entity)

    ingestion_results.append(result)

    print(
        f"[{result[4]}] {entity}: "
        f"inserted={result[2]:,}, "
        f"target={result[3]:,}"
    )

display(
    spark.createDataFrame(
        ingestion_results,
        [
            "entity",
            "before_count",
            "inserted_records",
            "after_count",
            "status"
        ]
    )
)

assert sum(r[3] for r in ingestion_results) == 23251

print("\nRecords inserted:", sum(r[2] for r in ingestion_results))
print("Total Bronze records:", sum(r[3] for r in ingestion_results))

print("[PASS] Bronze ingestion completed")

# COMMAND ----------

replay_results = [
    ingest_entity(entity)
    for entity in ORDER
]

assert all(r[4] == "SKIPPED" for r in replay_results)
assert sum(r[2] for r in replay_results) == 0

for entity in ORDER:
    validate_target(entity, exact=True)

source_total = datasets["transactions"].agg(
    F.sum("amount_pence")
).first()[0]

target_total = spark.table(
    "bankops.bronze.transactions"
).agg(
    F.sum("amount_pence")
).first()[0]

assert source_total == target_total

registry = spark.table(REGISTRY_TABLE).filter(
    (F.col("batch_id") == BATCH_ID)
    & (F.col("execution_mode") == MODE)
)

assert registry.count() == 8
assert registry.select("entity").distinct().count() == 8
assert registry.filter(
    F.col("fingerprint") != FINGERPRINT
).count() == 0

summary = {
    "phase": "8.7",
    "quality_gate": "PASS",
    "entities_ingested": 8,
    "source_records": VALIDATED_RECORDS,
    "new_records_inserted": sum(
        r[2] for r in ingestion_results
    ),
    "total_bronze_records": sum(
        r[3] for r in ingestion_results
    ),
    "source_target_mismatches": 0,
    "replayed_entities_skipped": len(replay_results),
    "replay_records_inserted": 0,
    "source_transaction_amount_pence": source_total,
    "target_transaction_amount_pence": target_total,
    "financial_difference_pence": target_total - source_total,
    "completed_registry_entries": registry.count(),
    "status": "PASS",
}

print("=" * 60)
print("BANKOPS AI - QUALITY-GATED BRONZE INGESTION")
print("=" * 60)
print(json.dumps(summary, indent=2))
print("[PASS] Phase 8.7 completed")

# COMMAND ----------

