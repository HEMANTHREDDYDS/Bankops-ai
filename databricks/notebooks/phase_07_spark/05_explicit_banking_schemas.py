# Databricks notebook source
import json
from pathlib import Path

from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    TimestampType,
    DateType,
)

spark.sql("USE CATALOG bankops")
spark.sql("USE SCHEMA bronze")
spark.sql("SET TIME ZONE 'UTC'")

BATCH_ID = "20261225T085103_b414d159a1a9"

BATCH_PATH = Path(
    "/Volumes/bankops/bronze/landing/development"
) / BATCH_ID

manifest = json.loads(
    (BATCH_PATH / "manifest.json").read_text()
)

assert (BATCH_PATH / "_SUCCESS").is_file()

print("Spark version:", spark.version)
print("Batch ID:", BATCH_ID)
print("Total records:", manifest["total_records"])

print("[PASS] Schema environment initialized")

# COMMAND ----------

transaction_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("account_id", StringType(), False),
    StructField("transaction_type", StringType(), False),
    StructField("direction", StringType(), False),
    StructField("amount_pence", LongType(), False),
    StructField("currency", StringType(), False),
    StructField("status", StringType(), False),
    StructField("channel", StringType(), False),
    StructField("transaction_timestamp", TimestampType(), False),
    StructField("ingestion_timestamp", TimestampType(), False),
])

print(transaction_schema.simpleString())

print("[PASS] Transaction schema defined")

# COMMAND ----------

transaction_path = str(
    BATCH_PATH
    / "transactions"
    / "transactions.jsonl"
)

transactions_typed = (
    spark.read
    .schema(transaction_schema)
    .option("mode", "FAILFAST")
    .json(transaction_path)
)

transactions_typed.printSchema()

display(transactions_typed.limit(10))

assert transactions_typed.count() == 10000

print("[PASS] Explicit transaction schema applied")

# COMMAND ----------

expected_types = {
    field.name: field.dataType.simpleString()
    for field in transaction_schema.fields
}

actual_types = dict(transactions_typed.dtypes)

schema_results = []

for column, expected_type in expected_types.items():

    actual_type = actual_types.get(column)

    schema_results.append({
        "column": column,
        "expected_type": expected_type,
        "actual_type": actual_type,
        "status": (
            "PASS"
            if actual_type == expected_type
            else "FAIL"
        )
    })

display(spark.createDataFrame(schema_results))

assert expected_types == actual_types

print("[PASS] All 10 column data types validated")

# COMMAND ----------

null_report = transactions_typed.agg(
    *[
        F.count(
            F.when(F.col(column).isNull(), 1)
        ).alias(column)
        for column in transactions_typed.columns
    ]
)

display(null_report)

null_counts = null_report.first().asDict()

assert all(
    count == 0
    for count in null_counts.values()
)

print("[PASS] No missing transaction fields")

# COMMAND ----------

transactions_with_latency = (
    transactions_typed
    .withColumn(
        "ingestion_latency_seconds",
        F.col("ingestion_timestamp").cast("long")
        - F.col("transaction_timestamp").cast("long")
    )
)

display(
    transactions_with_latency.select(
        "transaction_id",
        "transaction_timestamp",
        "ingestion_timestamp",
        "ingestion_latency_seconds"
    ).limit(10)
)

# COMMAND ----------

latency_summary = (
    transactions_with_latency
    .agg(
        F.min("ingestion_latency_seconds").alias("min_latency"),
        F.max("ingestion_latency_seconds").alias("max_latency"),
        F.round(
            F.avg("ingestion_latency_seconds"), 2
        ).alias("avg_latency"),
        F.count("*").alias("total_transactions")
    )
)

display(latency_summary)

invalid_latency = (
    transactions_with_latency
    .filter(
        (F.col("ingestion_latency_seconds") < 1)
        | (F.col("ingestion_latency_seconds") > 120)
    )
    .count()
)

assert invalid_latency == 0

print("Invalid latency records:", invalid_latency)
print("[PASS] Transaction ingestion latency validated")

# COMMAND ----------

BANKING_ENTITIES = [
    "branches",
    "customers",
    "accounts",
    "transactions",
    "card_payments",
    "loans",
    "settlements",
    "customer_changes",
]

banking_schemas = {}

for entity in BANKING_ENTITIES:

    table_name = f"bankops.bronze.{entity}"

    schema = spark.table(table_name).schema

    banking_schemas[entity] = schema

    print(
        f"{entity}: {len(schema.fields)} columns"
    )

assert len(banking_schemas) == 8

total_fields = sum(
    len(schema.fields)
    for schema in banking_schemas.values()
)

assert total_fields == 71

print("\nTotal banking entities:", len(banking_schemas))
print("Total schema fields:", total_fields)

print("[PASS] All banking schemas retrieved")

# COMMAND ----------

schema_inventory = []

for entity, schema in banking_schemas.items():

    for field in schema.fields:

        schema_inventory.append({
            "entity": entity,
            "column_name": field.name,
            "data_type": field.dataType.simpleString(),
            "nullable": field.nullable,
        })

schema_inventory_df = spark.createDataFrame(
    schema_inventory
)

display(
    schema_inventory_df.orderBy(
        "entity",
        "column_name"
    )
)

assert schema_inventory_df.count() == 71

print("[PASS] Banking schema inventory created")

# COMMAND ----------

def load_banking_entity(entry):

    entity = entry["entity"]

    schema = banking_schemas[entity]

    path = str(
        BATCH_PATH / entry["relative_path"]
    )

    reader = (
        spark.read
        .schema(schema)
        .option("mode", "FAILFAST")
    )

    if entry["format"] == "csv":

        return (
            reader
            .option("header", True)
            .option("enforceSchema", False)
            .csv(path)
        )

    elif entry["format"] == "jsonl":

        return reader.json(path)

    else:

        raise ValueError(
            f"Unsupported format: {entry['format']}"
        )


print("[PASS] Reusable banking loader implemented")

# COMMAND ----------

import json
from pathlib import Path

BATCH_ID = "20261225T085103_b414d159a1a9"

BATCH_PATH = Path(
    "/Volumes/bankops/bronze/landing/development"
) / BATCH_ID

assert BATCH_PATH.is_dir(), "Batch directory missing"

assert (BATCH_PATH / "_SUCCESS").is_file()

manifest = json.loads(
    (BATCH_PATH / "manifest.json").read_text()
)

print("Batch ID:", manifest["batch_id"])
print("Total records:", manifest["total_records"])
print("Total files:", manifest["total_files"])

print("[PASS] Manifest restored successfully")

# COMMAND ----------

for name in [
    "manifest",
    "BATCH_PATH",
    "banking_schemas",
    "BANKING_ENTITIES",
    "load_banking_entity",
    "F",
]:
    print(
        name,
        "AVAILABLE" if name in globals() else "MISSING"
    )

# COMMAND ----------

typed_dataframes = {}

for entry in manifest["files"]:

    entity = entry["entity"]

    df = load_banking_entity(entry)

    typed_dataframes[entity] = df

    print(f"[PASS] DataFrame created: {entity}")

assert set(typed_dataframes) == set(BANKING_ENTITIES)

print("\nTotal DataFrames:", len(typed_dataframes))

print("[PASS] All banking DataFrames initialized")

# COMMAND ----------

validation_results = []

for entry in manifest["files"]:

    entity = entry["entity"]
    df = typed_dataframes[entity]

    expected_schema = banking_schemas[entity]

    schema_match = (
        df.schema.simpleString()
        == expected_schema.simpleString()
    )

    expected_count = entry["record_count"]
    actual_count = df.count()

    count_match = actual_count == expected_count

    validation_results.append({
        "entity": entity,
        "columns": len(df.columns),
        "expected_records": expected_count,
        "actual_records": actual_count,
        "schema_match": schema_match,
        "count_match": count_match,
        "status": (
            "PASS"
            if schema_match and count_match
            else "FAIL"
        ),
    })

display(
    spark.createDataFrame(
        validation_results
    ).orderBy("entity")
)

assert all(
    row["status"] == "PASS"
    for row in validation_results
)

assert sum(
    row["actual_records"]
    for row in validation_results
) == 23251

print("[PASS] All banking schemas and record counts validated")

# COMMAND ----------

from pyspark.sql import functions as F

required_field_results = []

for entity, df in typed_dataframes.items():

    required_columns = [
        column
        for column in df.columns
        if not (
            entity == "customer_changes"
            and column in {"before", "after"}
        )
    ]

    null_counts = df.agg(
        *[
            F.count(
                F.when(F.col(column).isNull(), 1)
            ).alias(column)
            for column in required_columns
        ]
    ).first().asDict()

    total_nulls = sum(null_counts.values())

    required_field_results.append({
        "entity": entity,
        "required_columns": len(required_columns),
        "missing_values": total_nulls,
        "status": (
            "PASS"
            if total_nulls == 0
            else "FAIL"
        ),
    })

display(
    spark.createDataFrame(
        required_field_results
    ).orderBy("entity")
)

assert all(
    row["status"] == "PASS"
    for row in required_field_results
)

print("[PASS] Required banking fields validated")

# COMMAND ----------

cdc_df = typed_dataframes["customer_changes"]

cdc_df.printSchema()

display(
    cdc_df.select(
        "event_id",
        "customer_id",
        "operation",
        "event_sequence",
        "before",
        "after",
    ).limit(5)
)

print("[PASS] CDC records inspected")

# COMMAND ----------

valid_cdc_condition = (
    (
        (F.col("operation") == "INSERT")
        & F.col("before").isNull()
        & F.col("after").isNotNull()
    )
    |
    (
        (F.col("operation") == "UPDATE")
        & F.col("before").isNotNull()
        & F.col("after").isNotNull()
    )
    |
    (
        (F.col("operation") == "DELETE")
        & F.col("before").isNotNull()
        & F.col("after").isNull()
    )
)

invalid_cdc = cdc_df.filter(
    ~F.coalesce(
        valid_cdc_condition,
        F.lit(False)
    )
)

invalid_cdc_count = invalid_cdc.count()

display(
    cdc_df.groupBy("operation")
    .count()
    .orderBy("operation")
)

assert invalid_cdc_count == 0

print("Invalid CDC records:", invalid_cdc_count)

print("[PASS] CDC operation structures validated")

# COMMAND ----------

assert len(typed_dataframes) == 8

assert total_fields == 71

assert all(
    row["status"] == "PASS"
    for row in validation_results
)

assert all(
    row["status"] == "PASS"
    for row in required_field_results
)

assert invalid_cdc_count == 0

print("=" * 65)
print("BANKOPS AI - EXPLICIT BANKING SCHEMA VALIDATION")
print("=" * 65)

print("Banking entities:", len(typed_dataframes))
print("Schema fields:", total_fields)

print(
    "Validated records:",
    sum(
        row["actual_records"]
        for row in validation_results
    )
)

print("Schema validation: PASS")
print("Record reconciliation: PASS")
print("Required field validation: PASS")
print("CDC structure validation: PASS")

print("\n[PASS] Phase 7.3 completed")

# COMMAND ----------

