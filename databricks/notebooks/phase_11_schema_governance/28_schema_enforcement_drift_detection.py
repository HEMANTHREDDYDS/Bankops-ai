# Databricks notebook source
import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid4().hex

SOURCE_TABLE = "bankops.bronze.transactions"

CONTRACT_PATH = Path(
    "/Volumes/bankops/governance/contracts/"
    "resolved_schemas_v1.json"
)

LANDING_PATH = Path(
    "/Volumes/bankops/bronze/landing/"
    f"schema_drift/{RUN_ID}"
)

TARGET_TABLE = (
    f"bankops.incidents.schema_enforcement_{RUN_ID}"
)

assert CONTRACT_PATH.exists()

contract = json.loads(CONTRACT_PATH.read_text())

assert contract["synthetic_only"] is True

CONTRACT_VERSION = contract["contract_version"]

transaction_contract = contract["entities"]["transactions"]

BASELINE_VERSION = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE}"
).select("version").first()[0]

source = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
)

SOURCE_SCHEMA = source.schema

EXPECTED_FIELDS = {
    field.name: field.dataType.simpleString()
    for field in SOURCE_SCHEMA.fields
}

CONTRACT_SCHEMA = contract["schemas"]["transactions"]

contract_df = spark.createDataFrame(
    [],
    schema=CONTRACT_SCHEMA
)

CONTRACT_FIELDS = {
    field.name: field.dataType.simpleString()
    for field in contract_df.schema.fields
}

assert EXPECTED_FIELDS == CONTRACT_FIELDS

assert len(EXPECTED_FIELDS) == 10

SOURCE_COUNT = source.count()

assert SOURCE_COUNT == 10000

LANDING_PATH.mkdir(parents=True, exist_ok=True)

spark.sql(f"""
CREATE TABLE {TARGET_TABLE}
USING DELTA
AS SELECT *
FROM {SOURCE_TABLE}
VERSION AS OF {BASELINE_VERSION}
WHERE 1 = 0
""").collect()

assert spark.table(TARGET_TABLE).count() == 0

print("=" * 60)
print("BANKOPS AI - SCHEMA ENFORCEMENT")
print("=" * 60)

print("Run ID:", RUN_ID)
print("Contract version:", CONTRACT_VERSION)
print("Source records:", SOURCE_COUNT)
print("Expected fields:", len(EXPECTED_FIELDS))

print(json.dumps(EXPECTED_FIELDS, indent=2))

print("[PASS] Existing contract loaded")
print("[PASS] Contract and Delta schema matched")
print("[PASS] Isolated target created")
print("[PASS] Cell 1 completed")

# COMMAND ----------

def compare_schema(dataframe, expected_fields=None):

    if expected_fields is None:
        expected_fields = EXPECTED_FIELDS

    actual_fields = {
        field.name: field.dataType.simpleString()
        for field in dataframe.schema.fields
    }

    missing = sorted(
        set(expected_fields) - set(actual_fields)
    )

    unexpected = sorted(
        set(actual_fields) - set(expected_fields)
    )

    mismatches = [
        {
            "column": column,
            "expected_type": expected_fields[column],
            "actual_type": actual_fields[column]
        }
        for column in sorted(
            set(expected_fields) & set(actual_fields)
        )
        if expected_fields[column] != actual_fields[column]
    ]

    duplicate_columns = sorted({
        column
        for column in dataframe.columns
        if dataframe.columns.count(column) > 1
    })

    errors = []

    if missing:
        errors.append("MISSING_REQUIRED_COLUMNS")

    if unexpected:
        errors.append("UNEXPECTED_COLUMNS")

    if mismatches:
        errors.append("DATA_TYPE_MISMATCH")

    if duplicate_columns:
        errors.append("DUPLICATE_COLUMN_NAMES")

    if missing or mismatches or duplicate_columns:
        classification = "BREAKING"

    elif unexpected:
        classification = "ADDITIVE"

    else:
        classification = "COMPATIBLE"

    return {
        "expected_column_count": len(expected_fields),
        "actual_column_count": len(dataframe.columns),
        "missing_columns": missing,
        "unexpected_columns": unexpected,
        "type_mismatches": mismatches,
        "duplicate_columns": duplicate_columns,
        "error_codes": errors,
        "classification": classification,
        "status": "PASS" if not errors else "BLOCKED"
    }


# Validate original banking data

baseline = (
    source.orderBy("transaction_id")
    .limit(1000)
)

baseline_result = compare_schema(baseline)

assert baseline_result["status"] == "PASS"
assert baseline_result["classification"] == "COMPATIBLE"

# Column order should not affect compatibility

reordered = baseline.select(
    *reversed(baseline.columns)
)

reordered_result = compare_schema(reordered)

assert reordered_result["status"] == "PASS"

print(json.dumps(baseline_result, indent=2))

print("[PASS] Schema comparison framework")
print("[PASS] Original schema accepted")
print("[PASS] Reordered columns accepted")
print("[PASS] Cell 2 completed")

# COMMAND ----------

scenarios = [
    (
        "SD001",
        "Missing currency",
        baseline.drop("currency"),
        "MISSING_REQUIRED_COLUMNS",
        "BREAKING"
    ),
    (
        "SD002",
        "Missing transaction ID",
        baseline.drop("transaction_id"),
        "MISSING_REQUIRED_COLUMNS",
        "BREAKING"
    ),
    (
        "SD003",
        "Unexpected device ID",
        baseline.withColumn(
            "device_id",
            F.lit("DEVICE_TEST_001")
        ),
        "UNEXPECTED_COLUMNS",
        "ADDITIVE"
    ),
    (
        "SD004",
        "Unexpected fraud score",
        baseline.withColumn(
            "fraud_score",
            F.lit(0.85)
        ),
        "UNEXPECTED_COLUMNS",
        "ADDITIVE"
    ),
    (
        "SD005",
        "Renamed transaction ID",
        baseline.withColumnRenamed(
            "transaction_id",
            "txn_id"
        ),
        "MISSING_REQUIRED_COLUMNS",
        "BREAKING"
    ),
    (
        "SD006",
        "Amount converted to string",
        baseline.withColumn(
            "amount_pence",
            F.col("amount_pence").cast("string")
        ),
        "DATA_TYPE_MISMATCH",
        "BREAKING"
    ),
    (
        "SD007",
        "Timestamp converted to string",
        baseline.withColumn(
            "transaction_timestamp",
            F.col("transaction_timestamp").cast("string")
        ),
        "DATA_TYPE_MISMATCH",
        "BREAKING"
    ),
    (
        "SD008",
        "Duplicate currency column",
        baseline.select(
            "*",
            F.col("currency").alias("currency")
        ),
        "DUPLICATE_COLUMN_NAMES",
        "BREAKING"
    )
]

drift_results = []

for (
    scenario_id,
    description,
    dataframe,
    expected_error,
    expected_classification
) in scenarios:

    result = compare_schema(dataframe)

    detected = (
        result["status"] == "BLOCKED"
        and expected_error in result["error_codes"]
        and result["classification"] == expected_classification
    )

    assert detected, (
        f"Schema drift not detected: {scenario_id}"
    )

    drift_results.append({
        "scenario_id": scenario_id,
        "description": description,
        "expected_error": expected_error,
        "detected": detected,
        **result
    })

    print(
        f"[DETECTED] {scenario_id}: "
        f"{description} | "
        f"{result['classification']}"
    )

assert len(drift_results) == 8

assert all(
    result["detected"]
    for result in drift_results
)

assert spark.table(TARGET_TABLE).count() == 0

display(
    spark.createDataFrame([
        (
            result["scenario_id"],
            result["description"],
            result["classification"],
            ", ".join(result["error_codes"]),
            result["status"]
        )
        for result in drift_results
    ], [
        "scenario_id",
        "description",
        "classification",
        "error_codes",
        "status"
    ])
)

print("[PASS] All 8 schema drift scenarios detected")
print("[PASS] Invalid schemas blocked")
print("[PASS] No invalid data written")
print("[PASS] Cell 3 completed")

# COMMAND ----------

from datetime import date


def serialize_value(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()

    raise TypeError(f"Unsupported type: {type(value)}")


valid_record = (
    baseline.orderBy("transaction_id")
    .first()
    .asDict(recursive=True)
)

valid_payload = json.dumps(
    valid_record,
    default=serialize_value
)

valid_record = json.loads(valid_payload)


def reject_duplicate_json_keys(pairs):
    result = {}

    for key, value in pairs:
        if key in result:
            raise ValueError("DUPLICATE_JSON_KEY")

        result[key] = value

    return result


def validate_raw_payload(payload):

    try:
        record = json.loads(
            payload,
            object_pairs_hook=reject_duplicate_json_keys
        )

    except json.JSONDecodeError:
        return ["MALFORMED_JSON"]

    except ValueError:
        return ["DUPLICATE_JSON_KEY"]

    if not isinstance(record, dict):
        return ["INVALID_JSON_STRUCTURE"]

    errors = []

    missing = set(EXPECTED_FIELDS) - set(record)
    unexpected = set(record) - set(EXPECTED_FIELDS)

    if missing:
        errors.append("MISSING_REQUIRED_FIELDS")

    if unexpected:
        errors.append("UNEXPECTED_FIELDS")

    for column, expected_type in EXPECTED_FIELDS.items():

        if column not in record:
            continue

        value = record[column]

        if value is None:
            errors.append(f"NULL_REQUIRED_FIELD:{column}")
            continue

        if expected_type == "string":

            if not isinstance(value, str):
                errors.append(f"INVALID_TYPE:{column}")

        elif expected_type == "bigint":

            if (
                type(value) is not int
                or not -(2**63) <= value <= 2**63 - 1
            ):
                errors.append(f"INVALID_TYPE:{column}")

        elif expected_type == "timestamp":

            if not isinstance(value, str):
                errors.append(f"INVALID_TIMESTAMP:{column}")
                continue

            try:
                datetime.fromisoformat(
                    value.replace("Z", "+00:00")
                )
            except ValueError:
                errors.append(f"INVALID_TIMESTAMP:{column}")

        else:
            errors.append(
                f"UNSUPPORTED_CONTRACT_TYPE:{column}"
            )

    return sorted(set(errors))


# Construct controlled invalid payloads

payload_scenarios = [
    (
        "JP001",
        '{"transaction_id":',
        "MALFORMED_JSON"
    ),
    (
        "JP002",
        json.dumps([valid_record]),
        "INVALID_JSON_STRUCTURE"
    ),
    (
        "JP003",
        json.dumps({
            key: value
            for key, value in valid_record.items()
            if key != "currency"
        }),
        "MISSING_REQUIRED_FIELDS"
    ),
    (
        "JP004",
        json.dumps({
            **valid_record,
            "device_id": "UNKNOWN_DEVICE"
        }),
        "UNEXPECTED_FIELDS"
    ),
    (
        "JP005",
        json.dumps({
            **valid_record,
            "amount_pence": "invalid_amount"
        }),
        "INVALID_TYPE:amount_pence"
    ),
    (
        "JP006",
        json.dumps({
            **valid_record,
            "transaction_timestamp": "invalid_date"
        }),
        "INVALID_TIMESTAMP:transaction_timestamp"
    ),
    (
        "JP007",
        json.dumps({
            **valid_record,
            "transaction_id": None
        }),
        "NULL_REQUIRED_FIELD:transaction_id"
    ),
    (
        "JP008",
        valid_payload[:-1] + ', "currency": "GBP"}',
        "DUPLICATE_JSON_KEY"
    )
]

assert validate_raw_payload(valid_payload) == []

payload_results = []

for scenario_id, payload, expected_error in payload_scenarios:

    errors = validate_raw_payload(payload)

    detected = expected_error in errors

    assert detected, (
        f"Payload failure not detected: {scenario_id}"
    )

    payload_results.append({
        "scenario_id": scenario_id,
        "expected_error": expected_error,
        "error_codes": errors,
        "original_payload": payload,
        "detected": detected,
        "status": "BLOCKED"
    })

    print(
        f"[DETECTED] {scenario_id}: "
        f"{', '.join(errors)}"
    )

assert len(payload_results) == 8

# Preserve original invalid payloads as evidence

payload_path = LANDING_PATH / "rejected_payloads.jsonl"

with payload_path.open("x", encoding="utf-8") as handle:
    for result in payload_results:
        handle.write(json.dumps(result) + "\n")

assert payload_path.exists()

print("[PASS] Valid JSON payload accepted")
print("[PASS] All 8 invalid payload scenarios detected")
print("[PASS] Original invalid payloads preserved")
print("[PASS] Cell 4 completed")

# COMMAND ----------

def table_version(table_name):
    return spark.sql(
        f"DESCRIBE HISTORY {table_name}"
    ).select("version").first()[0]


def publish_validated(dataframe):

    validation = compare_schema(dataframe)

    if validation["status"] != "PASS":
        raise ValueError(
            "SCHEMA_VALIDATION_FAILED:"
            + ",".join(validation["error_codes"])
        )

    ordered = dataframe.select(*EXPECTED_FIELDS)

    invalid_required = F.lit(False)

    for column in EXPECTED_FIELDS:
        invalid_required = (
            invalid_required
            | F.col(column).isNull()
        )

    if ordered.filter(invalid_required).limit(1).count():
        raise ValueError("NULL_REQUIRED_FIELDS")

    if ordered.filter(
        F.trim(F.col("transaction_id")) == ""
    ).limit(1).count():
        raise ValueError("INVALID_TRANSACTION_KEY")

    incoming_count = ordered.count()

    if (
        ordered.select("transaction_id")
        .distinct().count() != incoming_count
    ):
        raise ValueError("DUPLICATE_TRANSACTION_KEYS")

    # Insert-only publication

    existing = spark.table(TARGET_TABLE)

    matched = ordered.alias("s").join(
        existing.alias("t"),
        F.col("s.transaction_id")
        == F.col("t.transaction_id"),
        "inner"
    )

    payload_difference = F.lit(False)

    for column in EXPECTED_FIELDS:
        if column != "transaction_id":
            payload_difference = (
                payload_difference
                | ~F.col(f"s.{column}").eqNullSafe(
                    F.col(f"t.{column}")
                )
            )

    if matched.filter(payload_difference).limit(1).count():
        raise ValueError("EXISTING_TRANSACTION_CONFLICT")

    before = existing.count()

    view = f"schema_validated_{uuid4().hex}"

    ordered.createOrReplaceTempView(view)

    try:
        spark.sql(f"""
            MERGE INTO {TARGET_TABLE} t
            USING {view} s
            ON t.transaction_id = s.transaction_id

            WHEN NOT MATCHED THEN INSERT *
        """).collect()

    finally:
        spark.catalog.dropTempView(view)

    after = spark.table(TARGET_TABLE).count()

    return after - before


# Test actual publication gate

version_before_invalid = table_version(TARGET_TABLE)

blocked_publications = 0

for scenario_id, _, dataframe, _, _ in scenarios:

    try:
        publish_validated(dataframe)

    except ValueError as error:

        assert str(error).startswith(
            "SCHEMA_VALIDATION_FAILED:"
        )

        blocked_publications += 1

        print(f"[BLOCKED] Publication: {scenario_id}")

    else:
        raise AssertionError(
            f"Invalid schema published: {scenario_id}"
        )

assert blocked_publications == 8

assert (
    table_version(TARGET_TABLE)
    == version_before_invalid
)

assert spark.table(TARGET_TABLE).count() == 0

# Publish approved records

inserted = publish_validated(baseline)

assert inserted == 1000

# Replay approved records

replay_inserted = publish_validated(baseline)

assert replay_inserted == 0

# Exact record reconciliation

target = spark.table(TARGET_TABLE).select(
    *baseline.columns
)

assert target.count() == 1000

missing = baseline.exceptAll(target).count()

unexpected = target.exceptAll(baseline).count()

assert missing == 0
assert unexpected == 0

duplicates = target.count() - (
    target.select("transaction_id").distinct().count()
)

assert duplicates == 0

expected_amount = baseline.agg(
    F.sum("amount_pence")
).first()[0]

actual_amount = target.agg(
    F.sum("amount_pence")
).first()[0]

financial_difference = actual_amount - expected_amount

assert financial_difference == 0

# Original Bronze protection

assert table_version(SOURCE_TABLE) == BASELINE_VERSION

# Export execution evidence

summary = {
    "phase": "11.1-11.5",
    "run_id": RUN_ID,
    "contract_version": CONTRACT_VERSION,
    "contract_schema_match": True,
    "expected_schema_fields": len(EXPECTED_FIELDS),
    "expected_fields": EXPECTED_FIELDS,
    "source_records": SOURCE_COUNT,
    "compatible_schema_tests_passed": 2,
    "schema_drift_scenarios": len(drift_results),
    "schema_drift_detected": sum(
        result["detected"]
        for result in drift_results
    ),
    "breaking_changes_detected": sum(
        result["classification"] == "BREAKING"
        for result in drift_results
    ),
    "additive_changes_detected": sum(
        result["classification"] == "ADDITIVE"
        for result in drift_results
    ),
    "invalid_payload_scenarios": len(payload_results),
    "invalid_payloads_detected": sum(
        result["detected"]
        for result in payload_results
    ),
    "total_failure_scenarios_detected": (
        len(drift_results) + len(payload_results)
    ),
    "blocked_publications": blocked_publications,
    "target_unchanged_during_invalid_publications": True,
    "valid_records_inserted": inserted,
    "replay_records_inserted": replay_inserted,
    "final_target_records": target.count(),
    "duplicate_primary_keys": duplicates,
    "missing_records": missing,
    "unexpected_records": unexpected,
    "expected_amount_pence": expected_amount,
    "actual_amount_pence": actual_amount,
    "financial_difference_pence": financial_difference,
    "original_bronze_version_unchanged": True,
    "source_target_equality": "PASS",
    "source_table": SOURCE_TABLE,
    "baseline_version": BASELINE_VERSION,
    "target_table": TARGET_TABLE,
    "rejected_payload_path": str(payload_path),
    "drift_results": drift_results,
    "payload_results": [
        {
            key: value
            for key, value in result.items()
            if key != "original_payload"
        }
        for result in payload_results
    ],
    "status": "PASS"
}

output = Path(
    "/Volumes/bankops/incidents/evidence/"
    f"phase_11_schema_enforcement_{RUN_ID}.json"
)

with output.open("x", encoding="utf-8") as handle:
    json.dump(summary, handle, indent=2)

assert json.loads(output.read_text()) == summary

print("=" * 60)
print("BANKOPS AI - SCHEMA ENFORCEMENT VALIDATION")
print("=" * 60)

# Print concise summary

print(json.dumps({
    key: value
    for key, value in summary.items()
    if key not in {
        "drift_results",
        "payload_results",
        "expected_fields"
    }
}, indent=2))

print("\nEvidence:", output)

print("[PASS] Schema contract enforcement")
print("[PASS] All 16 failure scenarios detected")
print("[PASS] Invalid schema publications blocked")
print("[PASS] Valid records published")
print("[PASS] Replay protection")
print("[PASS] Financial reconciliation")
print("[PASS] Original Bronze data unchanged")
print("[PASS] Phase 11.1-11.5 completed")

# COMMAND ----------
