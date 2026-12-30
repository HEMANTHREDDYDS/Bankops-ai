# Databricks notebook source
import json
import uuid
from functools import reduce
from pathlib import Path

from pyspark.sql import functions as F

spark.sql("SET TIME ZONE 'UTC'")

RUN_ID = uuid.uuid4().hex

KEYS = {
    "branches": "branch_id",
    "customers": "customer_id",
    "accounts": "account_id",
    "transactions": "transaction_id",
    "card_payments": "payment_id",
    "loans": "loan_id",
    "settlements": "settlement_id",
    "customer_changes": "event_id",
}

EXPECTED_COUNTS = dict(zip(
    KEYS,
    [20, 1000, 2000, 10000, 5000, 500, 4526, 205],
))

FIELD_COUNTS = dict(zip(
    KEYS,
    [6, 11, 9, 10, 9, 10, 8, 8],
))

ALLOWED = {
    "branches": {
        "status": "ACTIVE INACTIVE",
    },
    "customers": {
        "customer_segment": "RETAIL PREMIUM BUSINESS",
        "risk_rating": "LOW MEDIUM HIGH",
        "kyc_status": "VERIFIED PENDING REJECTED",
        "status": "ACTIVE INACTIVE SUSPENDED",
    },
    "accounts": {
        "account_type": "CURRENT SAVINGS BUSINESS",
        "currency": "GBP",
        "status": "ACTIVE FROZEN CLOSED",
    },
    "transactions": {
        "transaction_type": "DEPOSIT WITHDRAWAL TRANSFER PAYMENT REFUND",
        "direction": "CREDIT DEBIT",
        "currency": "GBP",
        "status": "SUCCESS FAILED PENDING",
        "channel": "MOBILE WEB ATM BRANCH API",
    },
    "card_payments": {
        "currency": "GBP",
        "payment_status": "APPROVED DECLINED PENDING REVERSED",
    },
    "loans": {
        "loan_type": "PERSONAL MORTGAGE BUSINESS AUTO",
        "status": "ACTIVE CLOSED DEFAULTED",
    },
    "settlements": {
        "currency": "GBP",
        "settlement_status": "SETTLED PENDING FAILED",
    },
    "customer_changes": {
        "operation": "INSERT UPDATE DELETE",
    },
}


def version(table_name):
    return (
        spark.sql(f"DESCRIBE HISTORY {table_name}")
        .agg(F.max("version"))
        .first()[0]
    )


source_versions = {
    entity: version(f"bankops.bronze.{entity}")
    for entity in KEYS
}

bronze = {
    entity: spark.read
    .option("versionAsOf", source_versions[entity])
    .table(f"bankops.bronze.{entity}")
    for entity in KEYS
}


def normalize(entity, frame):
    for column in ALLOWED[entity]:
        frame = frame.withColumn(
            column,
            F.upper(F.trim(F.col(column))),
        )

    return frame


silver = {}

for entity, frame in bronze.items():
    assert frame.count() == EXPECTED_COUNTS[entity]
    assert len(frame.columns) == FIELD_COUNTS[entity]
    assert KEYS[entity] in frame.columns

    for column, data_type in frame.dtypes:
        if column.endswith("_pence"):
            assert data_type == "bigint"

        if column.endswith("_at") or column.endswith("_timestamp"):
            assert data_type == "timestamp"

    silver[entity] = normalize(entity, frame)

    print(f"[PASS] {entity:20} {frame.count():,} records")

assert sum(EXPECTED_COUNTS.values()) == 23251
assert sum(FIELD_COUNTS.values()) == 71

print("\n[PASS] Eight Bronze snapshots loaded")
print("[PASS] Critical schema types validated")
print("[PASS] Banking categorical values standardized")
print("[PASS] Cell 1 completed")

# COMMAND ----------

RULES = {
    "branches": "TRUE",
    "customers": """
        updated_at >= created_at
        AND date_of_birth <= CAST(created_at AS DATE)
    """,
    "accounts": """
        opening_balance_pence >= 0
        AND updated_at >= opened_at
    """,
    "transactions": """
        amount_pence > 0
        AND ingestion_timestamp >= transaction_timestamp
    """,
    "card_payments": """
        amount_pence > 0
        AND ingestion_timestamp >= payment_timestamp
    """,
    "loans": """
        principal_pence > 0
        AND outstanding_balance_pence >= 0
        AND outstanding_balance_pence <= principal_pence
        AND interest_rate_bps >= 0
        AND term_months > 0
        AND updated_at >= issued_at
        AND (status <> 'CLOSED' OR outstanding_balance_pence = 0)
    """,
    "settlements": """
        gross_amount_pence > 0
        AND fee_pence >= 0
        AND fee_pence <= gross_amount_pence
        AND net_amount_pence = gross_amount_pence - fee_pence
    """,
    "customer_changes": """
        event_sequence > 0
        AND ingestion_timestamp >= event_timestamp
        AND (
            (operation = 'INSERT' AND before IS NULL
                AND after.customer_id = customer_id)
            OR
            (operation = 'UPDATE'
                AND before.customer_id = customer_id
                AND after.customer_id = customer_id)
            OR
            (operation = 'DELETE' AND after IS NULL
                AND before.customer_id = customer_id)
        )
    """,
}


def valid_row(entity, frame):
    required = [
        column for column in frame.columns
        if column not in {"before", "after"}
    ]

    conditions = [
        F.col(column).isNotNull()
        for column in required
    ]

    conditions.extend(
        F.length(F.trim(F.col(column))) > 0
        for column, data_type in frame.dtypes
        if data_type == "string" and column in required
    )

    conditions.extend(
        F.col(column).isin(values.split())
        for column, values in ALLOWED[entity].items()
    )

    conditions.append(F.expr(RULES[entity]))

    return F.coalesce(
        reduce(lambda left, right: left & right, conditions),
        F.lit(False),
    )


quality_results = {}

for entity, frame in silver.items():
    invalid = frame.filter(~valid_row(entity, frame)).count()

    duplicates = (
        frame.count()
        - frame.select(KEYS[entity]).distinct().count()
    )

    quality_results[entity] = {
        "invalid_records": invalid,
        "duplicate_records": duplicates,
    }

    assert invalid == 0, f"Invalid records in {entity}: {invalid}"
    assert duplicates == 0

    print(f"[PASS] {entity}: completeness, business rules, uniqueness")

foreign_keys = [
    ("accounts", "customer_id", "customers"),
    ("accounts", "branch_id", "branches"),
    ("transactions", "account_id", "accounts"),
    ("card_payments", "account_id", "accounts"),
    ("loans", "customer_id", "customers"),
    ("settlements", "payment_id", "card_payments"),
]

for child, key, parent in foreign_keys:
    orphans = silver[child].join(
        silver[parent].select(key),
        key,
        "left_anti",
    ).count()

    assert orphans == 0
    print(f"[PASS] Foreign key: {child}.{key}")

financial_exceptions = (
    silver["settlements"].alias("s")
    .join(
        silver["card_payments"].alias("p"),
        "payment_id",
    )
    .filter(
        (F.col("s.gross_amount_pence") != F.col("p.amount_pence"))
        | (F.col("s.currency") != F.col("p.currency"))
        | (F.col("p.payment_status") != "APPROVED")
    )
).count()

assert financial_exceptions == 0

print("\n[PASS] All eight entities validated")
print("[PASS] Six foreign keys validated")
print("[PASS] Settlement financial reconciliation")
print("[PASS] Cell 2 completed")

# COMMAND ----------

clean = silver["transactions"].orderBy(
    "transaction_id"
).limit(100)

sample = clean.limit(1)
TRANSACTION_COLUMNS = clean.columns

duplicate = sample

negative = (
    sample.withColumn("transaction_id", F.lit(f"TEST_NEG_{RUN_ID}"))
    .withColumn("amount_pence", F.lit(-100).cast("bigint"))
)

missing_amount = (
    sample.withColumn("transaction_id", F.lit(f"TEST_NULL_{RUN_ID}"))
    .withColumn("amount_pence", F.lit(None).cast("bigint"))
)

orphan = (
    sample.withColumn("transaction_id", F.lit(f"TEST_ORPHAN_{RUN_ID}"))
    .withColumn("account_id", F.lit("NONEXISTENT_ACCOUNT"))
)

corrupted = (
    clean.unionByName(duplicate)
    .unionByName(negative)
    .unionByName(missing_amount)
    .unionByName(orphan)
)

distinct = corrupted.dropDuplicates()

duplicate_rejects = (
    corrupted.exceptAll(distinct)
    .withColumn("quarantine_reason", F.lit("EXACT_DUPLICATE"))
)

classified = (
    distinct.join(
        silver["accounts"].select("account_id")
        .withColumn("_account_exists", F.lit(True)),
        "account_id",
        "left",
    )
    .withColumn(
        "quarantine_reason",
        F.when(F.col("amount_pence").isNull(), "MISSING_AMOUNT")
        .when(F.col("amount_pence") <= 0, "INVALID_AMOUNT")
        .when(F.col("_account_exists").isNull(), "ORPHAN_ACCOUNT")
        .when(
            ~valid_row("transactions", distinct),
            "BUSINESS_RULE_VIOLATION",
        ),
    )
)

rejected = classified.filter(
    F.col("quarantine_reason").isNotNull()
).select(*TRANSACTION_COLUMNS, "quarantine_reason")

quarantine = rejected.unionByName(duplicate_rejects)

accepted = classified.filter(
    F.col("quarantine_reason").isNull()
).select(*TRANSACTION_COLUMNS)

assert corrupted.count() == 104
assert quarantine.count() == 4
assert accepted.count() == 100

assert clean.exceptAll(accepted).count() == 0
assert accepted.exceptAll(clean).count() == 0

QUARANTINE_TABLE = (
    f"bankops.quarantine.silver_quality_test_{RUN_ID}"
)

view = f"silver_quarantine_{RUN_ID}"

quarantine.createOrReplaceTempView(view)

spark.sql(f"""
    CREATE TABLE {QUARANTINE_TABLE}
    USING DELTA
    AS SELECT * FROM {view}
""").collect()

display(
    quarantine.groupBy("quarantine_reason").count()
)

print("Corrupted test records:", 104)
print("Accepted records:", 100)
print("Quarantined records:", 4)

print("[PASS] Exact duplicate removed")
print("[PASS] Missing and invalid amounts detected")
print("[PASS] Orphan account detected")
print("[PASS] Clean transactions recovered")
print("[PASS] Cell 3 completed")

# COMMAND ----------

def assert_equal(expected, actual):
    assert dict(expected.dtypes) == dict(actual.dtypes)

    actual = actual.select(*expected.columns)

    assert expected.exceptAll(actual).count() == 0
    assert actual.exceptAll(expected).count() == 0


# Check all existing destinations before publishing anything.
for entity, frame in silver.items():
    table_name = f"bankops.silver.{entity}"

    if spark.catalog.tableExists(table_name):
        assert_equal(frame, spark.table(table_name))

assert all(
    version(f"bankops.bronze.{entity}") == original_version
    for entity, original_version in source_versions.items()
)

created_tables = 0
reused_tables = 0
silver_counts = {}

for entity, frame in silver.items():
    table_name = f"bankops.silver.{entity}"

    if spark.catalog.tableExists(table_name):
        reused_tables += 1
        print(f"[REUSED] {table_name}")
    else:
        view = f"silver_{entity}_{RUN_ID}"
        frame.createOrReplaceTempView(view)

        spark.sql(f"""
            CREATE TABLE {table_name}
            USING DELTA
            AS SELECT * FROM {view}
        """).collect()

        created_tables += 1
        print(f"[CREATED] {table_name}")

    published = spark.table(table_name)

    assert_equal(frame, published)

    silver_counts[entity] = published.count()

assert silver_counts == EXPECTED_COUNTS

bronze_amount = bronze["transactions"].agg(
    F.sum("amount_pence")
).first()[0]

silver_amount = spark.table(
    "bankops.silver.transactions"
).agg(F.sum("amount_pence")).first()[0]

financial_difference = silver_amount - bronze_amount

assert financial_difference == 0

assert all(
    version(f"bankops.bronze.{entity}") == original_version
    for entity, original_version in source_versions.items()
)

result = {
    "phase": "16.1-16.5",
    "run_id": RUN_ID,
    "bronze_entities": len(bronze),
    "silver_entities": len(silver_counts),
    "bronze_records": sum(EXPECTED_COUNTS.values()),
    "silver_records": sum(silver_counts.values()),
    "silver_record_counts": silver_counts,
    "created_tables": created_tables,
    "reused_tables": reused_tables,
    "quality_results": quality_results,
    "foreign_keys_validated": len(foreign_keys),
    "financial_exceptions": financial_exceptions,
    "controlled_test_records": corrupted.count(),
    "controlled_quarantined_records": quarantine.count(),
    "controlled_accepted_records": accepted.count(),
    "bronze_amount_pence": bronze_amount,
    "silver_amount_pence": silver_amount,
    "financial_difference_pence": financial_difference,
    "quality_gate": "PASS",
    "source_versions": source_versions,
    "original_bronze_versions_unchanged": True,
    "quarantine_table": QUARANTINE_TABLE,
    "status": "PASS",
}

evidence_path = (
    f"/Volumes/bankops/incidents/evidence/"
    f"phase_16_silver_{RUN_ID}.json"
)

with Path(evidence_path).open("x", encoding="utf-8") as file:
    json.dump(result, file, indent=2)

print("=" * 60)
print("BANKOPS AI - BRONZE TO SILVER PIPELINE")
print("=" * 60)

print(json.dumps(result, indent=2))

print("\nEvidence:", evidence_path)
print("[PASS] Bronze-to-Silver transformation")
print("[PASS] Quality-gated publication")
print("[PASS] Quarantine validation")
print("[PASS] Financial reconciliation")
print("[PASS] Original Bronze tables unchanged")
print("[PASS] Phase 16.1-16.5 completed")

# COMMAND ----------
