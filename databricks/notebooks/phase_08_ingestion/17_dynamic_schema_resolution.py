# Databricks notebook source
import json
import hashlib

from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

spark.sql("SET TIME ZONE 'UTC'")

metadata_path = Path(
    "/Volumes/bankops/governance/contracts/"
    "resolved_schemas_v1.json"
)

batch_path = Path(
    "/Volumes/bankops/bronze/landing/development/"
    "20261225T085103_b414d159a1a9"
)

metadata = json.loads(metadata_path.read_text())
manifest = json.loads((batch_path / "manifest.json").read_text())

assert metadata["synthetic_only"] is True
assert manifest["synthetic_only"] is True
assert manifest["quality_status"] == "PASS"
assert (batch_path / "_SUCCESS").is_file()

schemas = {
    entity: spark.createDataFrame([], schema=ddl).schema
    for entity, ddl in metadata["schemas"].items()
}

assert len(schemas) == 8
assert sum(len(schema.fields) for schema in schemas.values()) == 71

for entity, schema in schemas.items():
    print(f"[PASS] {entity}: {len(schema.fields)} fields")

print("\nDynamic schemas resolved:", len(schemas))

# COMMAND ----------

datasets = {}
results = []

assert len(manifest["files"]) == 8
assert {
    entry["entity"] for entry in manifest["files"]
} == set(schemas)

for entry in manifest["files"]:
    entity = entry["entity"]
    path = (batch_path / entry["relative_path"]).resolve()

    assert path.is_relative_to(batch_path.resolve())
    assert path.stat().st_size == entry["size_bytes"]

    digest = hashlib.sha256()

    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)

    assert digest.hexdigest() == entry["sha256"]

    reader = (
        spark.read
        .schema(schemas[entity])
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
        raise ValueError("Unsupported file format")

    required = [
        field.name
        for field in schemas[entity].fields
        if field.name not in {"before", "after"}
    ]

    checks = df.agg(
        F.count("*").alias("records"),
        *[
            F.count(F.when(F.col(column).isNull(), 1))
            .alias(f"null_{column}")
            for column in required
        ]
    ).first().asDict()

    assert checks["records"] == entry["record_count"]
    assert all(
        checks[f"null_{column}"] == 0
        for column in required
    )

    datasets[entity] = df

    results.append((
        entity,
        entry["format"],
        checks["records"],
        len(df.columns),
        "PASS",
    ))

display(spark.createDataFrame(
    results,
    ["entity", "format", "records", "fields", "status"]
))

assert sum(row[2] for row in results) == 23251

# COMMAND ----------

def schema_signature(schema):
    return [
        (field.name, field.dataType.simpleString())
        for field in schema.fields
    ]


for entity, expected in schemas.items():
    actual = spark.table(f"bankops.bronze.{entity}").schema

    assert schema_signature(actual) == schema_signature(expected), (
        f"Target schema mismatch: {entity}"
    )

    print(f"[PASS] Target schema: {entity}")

cdc = datasets["customer_changes"]

for column in ["before", "after"]:
    nested = schemas["customer_changes"][column].dataType

    assert isinstance(nested, StructType)

    assert schema_signature(nested) == schema_signature(
        schemas["customers"]
    )

    for field in nested.fields:
        invalid = cdc.filter(
            F.col(column).isNotNull()
            & F.col(f"{column}.{field.name}").isNull()
        ).count()

        assert invalid == 0, f"Missing nested field: {column}.{field.name}"

invalid_cdc = cdc.filter(
    ~(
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
).count()

assert invalid_cdc == 0

print("\nTarget schemas matched: 8")
print("Nested CDC completeness: PASS")
print("Invalid CDC structures:", invalid_cdc)

cdc.printSchema()

# COMMAND ----------

transactions = datasets["transactions"]
expected = schemas["transactions"]

scenarios = {
    "Missing column": transactions.drop("currency"),

    "Unexpected column": transactions.withColumn(
        "unknown_field", F.lit("unexpected")
    ),

    "Incorrect data type": transactions.withColumn(
        "amount_pence", F.col("amount_pence").cast("string")
    ),

    "Renamed column": transactions.withColumnRenamed(
        "transaction_id", "incorrect_id"
    ),
}

detected = 0

for name, corrupted in scenarios.items():
    mismatch = (
        schema_signature(corrupted.schema)
        != schema_signature(expected)
    )

    assert mismatch, f"Undetected schema failure: {name}"

    detected += 1
    print(f"[PASS] Detected: {name}")

summary = {
    "phase": "8.4",
    "schemas_resolved": len(schemas),
    "top_level_fields": sum(
        len(schema.fields) for schema in schemas.values()
    ),
    "source_records": sum(row[2] for row in results),
    "target_schema_mismatches": 0,
    "invalid_cdc_structures": invalid_cdc,
    "schema_failures_detected": detected,
    "records_written": 0,
    "status": "PASS",
}

print("\n" + "=" * 60)
print("BANKOPS AI - DYNAMIC SCHEMA RESOLUTION")
print("=" * 60)
print(json.dumps(summary, indent=2))
print("\n[PASS] Phase 8.4 completed")

# COMMAND ----------

