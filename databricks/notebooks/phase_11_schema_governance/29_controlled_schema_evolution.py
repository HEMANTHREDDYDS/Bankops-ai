# Databricks notebook source
import json
from datetime import UTC, datetime, timezone
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid4().hex

PREVIOUS_EVIDENCE = Path(
    "/Volumes/bankops/incidents/evidence/"
    "phase_11_schema_enforcement_"
    "661c165f90784ad28ed2c0fa1bbe8b90.json"
)

previous = json.loads(
    PREVIOUS_EVIDENCE.read_text()
)

assert previous["status"] == "PASS"

SOURCE_TABLE = previous["source_table"]
BASELINE_VERSION = previous["baseline_version"]
PREVIOUS_TARGET = previous["target_table"]

TARGET_TABLE = (
    f"bankops.incidents.schema_evolution_{RUN_ID}"
)

GOVERNANCE_TABLE = (
    "bankops.governance.schema_evolution_audit"
)

CONTRACT_DIRECTORY = Path(
    "/Volumes/bankops/governance/contracts/"
    f"schema_evolution/{RUN_ID}"
)

QUARANTINE_DIRECTORY = Path(
    "/Volumes/bankops/quarantine/rejected_files/"
    f"schema_evolution/{RUN_ID}"
)

for directory in [
    CONTRACT_DIRECTORY,
    QUARANTINE_DIRECTORY
]:
    directory.mkdir(
        parents=True,
        exist_ok=True
    )

source = (
    spark.read
    .option("versionAsOf", BASELINE_VERSION)
    .table(SOURCE_TABLE)
)

historical = (
    source.orderBy("transaction_id")
    .limit(1000)
)

EXPECTED_FIELDS = {
    field.name: field.dataType.simpleString()
    for field in source.schema.fields
}

assert previous["expected_fields"] == EXPECTED_FIELDS

assert len(EXPECTED_FIELDS) == 10

def table_version(table):
    return spark.sql(
        f"DESCRIBE HISTORY {table}"
    ).select("version").first()[0]


def assert_equal(left, right):
    right = right.select(*left.columns)

    assert left.exceptAll(right).limit(1).count() == 0
    assert right.exceptAll(left).limit(1).count() == 0


assert_equal(
    historical,
    spark.table(PREVIOUS_TARGET)
)

PREVIOUS_TARGET_VERSION = table_version(
    PREVIOUS_TARGET
)

# Create isolated evolution target

spark.sql(f"""
CREATE TABLE {TARGET_TABLE}
USING DELTA
AS SELECT *
FROM {PREVIOUS_TARGET}
""").collect()

assert spark.table(TARGET_TABLE).count() == 1000

# Persistent governance audit table

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOVERNANCE_TABLE} (
    event_id STRING NOT NULL,
    run_id STRING NOT NULL,
    event_type STRING,
    contract_version STRING,
    classification STRING,
    decision STRING,
    details STRING,
    event_timestamp TIMESTAMP
)
USING DELTA
""").collect()


def audit_event(
    event_type,
    contract_version,
    classification,
    decision,
    details
):
    record = [(
        uuid4().hex,
        RUN_ID,
        event_type,
        contract_version,
        classification,
        decision,
        json.dumps(details, default=str),
        datetime.now(UTC)
    )]

    audit_df = spark.createDataFrame(
        record,
        schema=spark.table(GOVERNANCE_TABLE).schema
    )

    audit_df.write.mode("append").saveAsTable(
        GOVERNANCE_TABLE
    )


audit_event(
    "INITIALIZATION",
    "1.0.0",
    "COMPATIBLE",
    "ACCEPTED",
    {"historical_records": 1000}
)

print("Run ID:", RUN_ID)
print("Existing contract fields:", len(EXPECTED_FIELDS))
print("Historical transactions:", historical.count())
print("Evolution target:", TARGET_TABLE)

print("[PASS] Previous schema context restored")
print("[PASS] Isolated evolution target created")
print("[PASS] Governance audit initialized")
print("[PASS] Cell 1 completed")

# COMMAND ----------

APPROVED_ADDITIONS = {
    "device_id": "string",
    "fraud_score": "double"
}

EVOLVED_FIELDS = {
    **EXPECTED_FIELDS,
    **APPROVED_ADDITIONS
}


def classify_schema(dataframe, expected_fields):

    actual = {
        field.name: field.dataType.simpleString()
        for field in dataframe.schema.fields
    }

    missing = sorted(
        set(expected_fields) - set(actual)
    )

    additions = {
        column: actual[column]
        for column in sorted(
            set(actual) - set(expected_fields)
        )
    }

    mismatches = [
        column
        for column in expected_fields
        if column in actual
        and expected_fields[column] != actual[column]
    ]

    duplicates = sorted({
        column
        for column in dataframe.columns
        if dataframe.columns.count(column) > 1
    })

    if missing or mismatches or duplicates:
        classification = "BREAKING"

    elif additions:

        approved = all(
            column in APPROVED_ADDITIONS
            and APPROVED_ADDITIONS[column] == dtype
            for column, dtype in additions.items()
        )

        classification = (
            "APPROVABLE_ADDITIVE"
            if approved
            else "UNAPPROVED_ADDITIVE"
        )

    else:
        classification = "COMPATIBLE"

    return {
        "classification": classification,
        "missing_columns": missing,
        "added_columns": additions,
        "type_mismatches": mismatches,
        "duplicate_columns": duplicates
    }


# Select 200 new transactions

new_transactions = (
    source.join(
        historical.select("transaction_id"),
        on="transaction_id",
        how="left_anti"
    )
    .orderBy("transaction_id")
    .limit(200)
    .select(*EXPECTED_FIELDS)
)

assert new_transactions.count() == 200

evolved_batch = (
    new_transactions
    .withColumn(
        "device_id",
        F.concat(
            F.lit("DEVICE_"),
            F.col("transaction_id")
        )
    )
    .withColumn(
        "fraud_score",
        F.lit(0.25).cast("double")
    )
)

proposal = classify_schema(
    evolved_batch,
    EXPECTED_FIELDS
)

assert (
    proposal["classification"]
    == "APPROVABLE_ADDITIVE"
)

assert proposal["added_columns"] == APPROVED_ADDITIONS

audit_event(
    "SCHEMA_PROPOSAL",
    "1.1.0",
    proposal["classification"],
    "PENDING_APPROVAL",
    proposal
)

# Controlled approval simulation

APPROVAL_GRANTED = True

assert APPROVAL_GRANTED is True

contract_v1 = {
    "version": "1.0.0",
    "entity": "transactions",
    "synthetic_only": True,
    "required_fields": EXPECTED_FIELDS,
    "optional_fields": {},
    "status": "SUPERSEDED_IN_EXPERIMENT"
}

contract_v2 = {
    "version": "1.1.0",
    "previous_version": "1.0.0",
    "entity": "transactions",
    "synthetic_only": True,
    "required_fields": EXPECTED_FIELDS,
    "optional_fields": APPROVED_ADDITIONS,
    "approval_mode": "SIMULATED_MANUAL_APPROVAL",
    "approval_granted": APPROVAL_GRANTED,
    "status": "APPROVED"
}

for contract in [contract_v1, contract_v2]:

    path = CONTRACT_DIRECTORY / (
        f"transactions_v{contract['version']}.json"
    )

    with path.open("x", encoding="utf-8") as handle:
        json.dump(contract, handle, indent=2)

    assert json.loads(path.read_text()) == contract

audit_event(
    "SCHEMA_APPROVAL",
    "1.1.0",
    "APPROVABLE_ADDITIVE",
    "APPROVED",
    contract_v2
)

print(json.dumps(proposal, indent=2))

print("Previous version: 1.0.0")
print("Approved version: 1.1.0")
print("New optional columns:", APPROVED_ADDITIONS)

print("[PASS] Compatible additions identified")
print("[PASS] Controlled approval recorded")
print("[PASS] Versioned contracts saved")
print("[PASS] Cell 2 completed")

# COMMAND ----------

assert APPROVAL_GRANTED is True

assert contract_v2["version"] == "1.1.0"

version_before_evolution = table_version(
    TARGET_TABLE
)

# Explicitly add approved nullable columns

spark.sql(f"""
ALTER TABLE {TARGET_TABLE}
ADD COLUMNS (
    device_id STRING,
    fraud_score DOUBLE
)
""").collect()

version_after_evolution = table_version(
    TARGET_TABLE
)

assert (
    version_after_evolution
    > version_before_evolution
)

evolved_target = spark.table(TARGET_TABLE)

actual_fields = {
    field.name: field.dataType.simpleString()
    for field in evolved_target.schema.fields
}

assert actual_fields == EVOLVED_FIELDS

assert len(actual_fields) == 12

assert evolved_target.count() == 1000

# Historical records must remain unchanged

assert_equal(
    historical,
    evolved_target.select(*EXPECTED_FIELDS)
)

historical_nulls = evolved_target.filter(
    F.col("device_id").isNull()
    & F.col("fraud_score").isNull()
).count()

assert historical_nulls == 1000

audit_event(
    "SCHEMA_EVOLUTION",
    "1.1.0",
    "APPROVABLE_ADDITIVE",
    "APPLIED",
    {
        "old_field_count": 10,
        "new_field_count": 12,
        "historical_records_preserved": 1000
    }
)


def publish_versioned(batch, contract_version):

    if contract_version not in {
        "1.0.0",
        "1.1.0"
    }:
        raise ValueError("UNKNOWN_CONTRACT_VERSION")

    expected = (
        EXPECTED_FIELDS
        if contract_version == "1.0.0"
        else EVOLVED_FIELDS
    )

    validation = classify_schema(batch, expected)

    if validation["classification"] != "COMPATIBLE":
        raise ValueError(
            "SCHEMA_INCOMPATIBLE:"
            + validation["classification"]
        )

    # Adapt older contract to the evolved target

    if contract_version == "1.0.0":
        for column, dtype in APPROVED_ADDITIONS.items():
            batch = batch.withColumn(
                column,
                F.lit(None).cast(dtype)
            )

    batch = batch.select(*EVOLVED_FIELDS)

    invalid = F.lit(False)

    for column in EXPECTED_FIELDS:
        invalid = invalid | F.col(column).isNull()

    invalid = (
        invalid
        | (F.trim(F.col("transaction_id")) == "")
        | (F.col("amount_pence") < 0)
        | (F.col("currency") != "GBP")
        | F.isnan("fraud_score")
        | (F.col("fraud_score") < 0)
        | (F.col("fraud_score") > 1)
    )

    if batch.filter(invalid).limit(1).count():
        raise ValueError("INVALID_REQUIRED_VALUES")

    incoming_count = batch.count()

    if (
        batch.select("transaction_id")
        .distinct().count() != incoming_count
    ):
        raise ValueError("DUPLICATE_TRANSACTION_KEYS")

    existing = spark.table(TARGET_TABLE)

    matched = batch.alias("s").join(
        existing.alias("t"),
        F.col("s.transaction_id")
        == F.col("t.transaction_id"),
        "inner"
    )

    different = F.lit(False)

    for column in EVOLVED_FIELDS:
        if column != "transaction_id":
            different = (
                different
                | ~F.col(f"s.{column}").eqNullSafe(
                    F.col(f"t.{column}")
                )
            )

    if matched.filter(different).limit(1).count():
        raise ValueError("EXISTING_TRANSACTION_CONFLICT")

    before = existing.count()

    view = f"evolution_{uuid4().hex}"

    batch.createOrReplaceTempView(view)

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


# Publish new contract records

new_inserted = publish_versioned(
    evolved_batch,
    "1.1.0"
)

assert new_inserted == 200

# Replay protection

replay_inserted = publish_versioned(
    evolved_batch,
    "1.1.0"
)

assert replay_inserted == 0

assert spark.table(TARGET_TABLE).count() == 1200

print("Schema fields before:", 10)
print("Schema fields after:", 12)
print("Historical records preserved:", historical_nulls)
print("New records inserted:", new_inserted)
print("Replay inserts:", replay_inserted)

print("[PASS] Approved schema evolution applied")
print("[PASS] Historical records preserved")
print("[PASS] New contract records published")
print("[PASS] Replay protection")
print("[PASS] Cell 3 completed")

# COMMAND ----------

# Older source system sends another 100 records

used_keys = (
    historical.select("transaction_id")
    .unionByName(
        new_transactions.select("transaction_id")
    )
)

legacy_batch = (
    source.join(
        used_keys,
        on="transaction_id",
        how="left_anti"
    )
    .orderBy("transaction_id")
    .limit(100)
    .select(*EXPECTED_FIELDS)
)

assert legacy_batch.count() == 100

legacy_inserted = publish_versioned(
    legacy_batch,
    "1.0.0"
)

assert legacy_inserted == 100

assert spark.table(TARGET_TABLE).count() == 1300

audit_event(
    "LEGACY_COMPATIBILITY",
    "1.0.0",
    "COMPATIBLE",
    "ACCEPTED",
    {"legacy_records_inserted": 100}
)

print("[PASS] Legacy contract remains compatible")

# Six unauthorized change scenarios

invalid_scenarios = [
    (
        "SE001",
        evolved_batch.withColumn(
            "unknown_column",
            F.lit("UNAPPROVED")
        ),
        "1.1.0",
        "SCHEMA_INCOMPATIBLE:"
    ),
    (
        "SE002",
        evolved_batch.drop("currency"),
        "1.1.0",
        "SCHEMA_INCOMPATIBLE:"
    ),
    (
        "SE003",
        evolved_batch.withColumn(
            "amount_pence",
            F.col("amount_pence").cast("string")
        ),
        "1.1.0",
        "SCHEMA_INCOMPATIBLE:"
    ),
    (
        "SE004",
        evolved_batch.withColumn(
            "fraud_score",
            F.lit("HIGH")
        ),
        "1.1.0",
        "SCHEMA_INCOMPATIBLE:"
    ),
    (
        "SE005",
        evolved_batch,
        "9.9.9",
        "UNKNOWN_CONTRACT_VERSION"
    ),
    (
        "SE006",
        evolved_batch.withColumn(
            "fraud_score",
            F.lit(1.5)
        ),
        "1.1.0",
        "INVALID_REQUIRED_VALUES"
    )
]

version_before_rejections = table_version(
    TARGET_TABLE
)

rejections = []

for (
    scenario_id,
    dataframe,
    version,
    expected_error
) in invalid_scenarios:

    try:
        publish_versioned(dataframe, version)

    except ValueError as error:

        assert str(error).startswith(expected_error)

        rejection = {
            "run_id": RUN_ID,
            "scenario_id": scenario_id,
            "contract_version": version,
            "error": str(error),
            "record_count": dataframe.count(),
            "status": "QUARANTINED",
            "synthetic_only": True
        }

        # Preserve rejected synthetic batch

        rejected_path = (
            QUARANTINE_DIRECTORY
            / f"{scenario_id}.jsonl"
        )

        with rejected_path.open(
            "x",
            encoding="utf-8"
        ) as handle:

            for row in dataframe.collect():
                handle.write(
                    json.dumps(
                        row.asDict(recursive=True),
                        default=str
                    ) + "\n"
                )

        rejection["payload_path"] = str(
            rejected_path
        )

        rejections.append(rejection)

        audit_event(
            "SCHEMA_REJECTION",
            version,
            "INCOMPATIBLE_OR_INVALID",
            "QUARANTINED",
            rejection
        )

        print(
            f"[BLOCKED] {scenario_id}: {error}"
        )

    else:
        raise AssertionError(
            f"Invalid publication accepted: {scenario_id}"
        )

assert len(rejections) == 6

assert (
    table_version(TARGET_TABLE)
    == version_before_rejections
)

assert spark.table(TARGET_TABLE).count() == 1300

quarantine_manifest = (
    QUARANTINE_DIRECTORY / "manifest.json"
)

with quarantine_manifest.open(
    "x",
    encoding="utf-8"
) as handle:
    json.dump(rejections, handle, indent=2)

assert json.loads(
    quarantine_manifest.read_text()
) == rejections

# Validate quarantined file record counts

for rejection in rejections:

    with Path(
        rejection["payload_path"]
    ).open(encoding="utf-8") as handle:

        actual_count = sum(
            1 for line in handle if line.strip()
        )

    assert actual_count == rejection["record_count"]

print("Legacy records inserted:", legacy_inserted)
print("Unauthorized scenarios blocked:", len(rejections))

print("[PASS] All unauthorized changes blocked")
print("[PASS] Rejected batches quarantined")
print("[PASS] Quarantine manifest validated")
print("[PASS] Protected target unchanged")
print("[PASS] Cell 4 completed")

# COMMAND ----------

def adapt_legacy(dataframe):

    result = dataframe

    for column, dtype in APPROVED_ADDITIONS.items():
        result = result.withColumn(
            column,
            F.lit(None).cast(dtype)
        )

    return result.select(*EVOLVED_FIELDS)


# Construct expected final dataset

expected = (
    adapt_legacy(historical)
    .unionByName(evolved_batch)
    .unionByName(adapt_legacy(legacy_batch))
)

target = spark.table(TARGET_TABLE).select(
    *EVOLVED_FIELDS
)

assert expected.count() == 1300
assert target.count() == 1300

assert_equal(expected, target)

duplicates = target.count() - (
    target.select("transaction_id")
    .distinct().count()
)

assert duplicates == 0

# Verify optional field population

null_optional_records = target.filter(
    F.col("device_id").isNull()
    & F.col("fraud_score").isNull()
).count()

populated_optional_records = target.filter(
    F.col("device_id").isNotNull()
    & F.col("fraud_score").isNotNull()
).count()

assert null_optional_records == 1100
assert populated_optional_records == 200

# Financial reconciliation

expected_amount = expected.agg(
    F.sum("amount_pence")
).first()[0]

actual_amount = target.agg(
    F.sum("amount_pence")
).first()[0]

financial_difference = actual_amount - expected_amount

assert financial_difference == 0

# Original Bronze and previous experiment protection

assert table_version(SOURCE_TABLE) == BASELINE_VERSION

assert (
    table_version(PREVIOUS_TARGET)
    == PREVIOUS_TARGET_VERSION
)

assert_equal(
    historical,
    spark.table(PREVIOUS_TARGET)
)

# Final governance event

audit_event(
    "FINAL_VALIDATION",
    "1.1.0",
    "COMPATIBLE",
    "PASS",
    {
        "final_records": 1300,
        "duplicate_primary_keys": 0,
        "financial_difference_pence": 0
    }
)

audit_records = spark.table(
    GOVERNANCE_TABLE
).filter(
    F.col("run_id") == RUN_ID
)

audit_count = audit_records.count()

assert audit_count == 12

audit_types = {
    row["event_type"]
    for row in audit_records.select(
        "event_type"
    ).distinct().collect()
}

assert {
    "INITIALIZATION",
    "SCHEMA_PROPOSAL",
    "SCHEMA_APPROVAL",
    "SCHEMA_EVOLUTION",
    "LEGACY_COMPATIBILITY",
    "SCHEMA_REJECTION",
    "FINAL_VALIDATION"
}.issubset(audit_types)

assert audit_records.filter(
    F.col("decision") == "QUARANTINED"
).count() == 6

quarantined_records = sum(
    rejection["record_count"]
    for rejection in rejections
)

assert quarantined_records == 1200

# Save final execution evidence

summary = {
    "phase": "11.6-11.9",
    "run_id": RUN_ID,
    "previous_run_id": previous["run_id"],
    "previous_contract_version": "1.0.0",
    "approved_contract_version": "1.1.0",
    "approval_mode": "SIMULATED_MANUAL_APPROVAL",
    "approval_granted": True,
    "original_schema_fields": 10,
    "evolved_schema_fields": 12,
    "approved_optional_columns": APPROVED_ADDITIONS,
    "historical_records_preserved": 1000,
    "new_contract_records_inserted": new_inserted,
    "legacy_contract_records_inserted": legacy_inserted,
    "final_target_records": target.count(),
    "null_optional_field_records": null_optional_records,
    "populated_optional_field_records": (
        populated_optional_records
    ),
    "backward_compatibility": "PASS",
    "replay_records_inserted": replay_inserted,
    "unauthorized_scenarios_blocked": len(rejections),
    "quarantined_batch_count": len(rejections),
    "quarantined_record_occurrences": quarantined_records,
    "target_unchanged_during_rejections": True,
    "duplicate_primary_keys": duplicates,
    "expected_amount_pence": expected_amount,
    "actual_amount_pence": actual_amount,
    "financial_difference_pence": financial_difference,
    "governance_audit_events": audit_count,
    "original_bronze_version_unchanged": True,
    "previous_target_unchanged": True,
    "source_target_equality": "PASS",
    "contract_directory": str(CONTRACT_DIRECTORY),
    "quarantine_manifest": str(quarantine_manifest),
    "governance_table": GOVERNANCE_TABLE,
    "target_table": TARGET_TABLE,
    "status": "PASS"
}

output = Path(
    "/Volumes/bankops/incidents/evidence/"
    f"phase_11_schema_evolution_{RUN_ID}.json"
)

with output.open("x", encoding="utf-8") as handle:
    json.dump(summary, handle, indent=2)

assert json.loads(output.read_text()) == summary

print("=" * 60)
print("BANKOPS AI - SCHEMA EVOLUTION VALIDATION")
print("=" * 60)

print(json.dumps(summary, indent=2))

print("\nEvidence:", output)

print("[PASS] Approved schema evolution")
print("[PASS] Contract version management")
print("[PASS] Backward compatibility")
print("[PASS] Unauthorized changes blocked")
print("[PASS] Quarantine validation")
print("[PASS] Governance audit validation")
print("[PASS] Financial reconciliation")
print("[PASS] Original Bronze data unchanged")
print("[PASS] Phase 11.6-11.9 completed")

# COMMAND ----------
