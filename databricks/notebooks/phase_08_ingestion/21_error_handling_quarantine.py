# Databricks notebook source
import json

from pathlib import Path
from uuid import uuid4
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("SET TIME ZONE 'UTC'")

QUARANTINE_TABLE = "bankops.quarantine.rejected_records"

QUARANTINE_ROOT = Path(
    "/Volumes/bankops/quarantine/rejected_files"
)

RUN_ID = str(uuid4())
BATCH_ID = "20261225T085103_b414d159a1a9"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUARANTINE_TABLE} (
    quarantine_id STRING NOT NULL,
    run_id STRING NOT NULL,
    batch_id STRING NOT NULL,
    entity STRING,
    record_key STRING,
    scenario STRING,
    error_codes ARRAY<STRING>,
    original_payload STRING,
    status STRING,
    synthetic_only BOOLEAN,
    quarantined_at TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI rejected record evidence'
""")

transactions = spark.table("bankops.bronze.transactions")
accounts = spark.table("bankops.bronze.accounts")

baseline_count = transactions.count()

baseline_amount = transactions.agg(
    F.sum("amount_pence")
).first()[0]

assert baseline_count == 10000
assert baseline_amount == 497476727

print("Quarantine table:", QUARANTINE_TABLE)
print("Run ID:", RUN_ID)
print("Baseline transactions:", baseline_count)
print("Baseline amount:", baseline_amount)

print("[PASS] Quarantine infrastructure initialized")

# COMMAND ----------

sample = transactions.orderBy("transaction_id").limit(1)

def scenario(df, name):
    return df.withColumn("scenario", F.lit(name))


scenarios = [
    scenario(
        sample.withColumn(
            "amount_pence", F.lit(-500).cast("long")
        ),
        "NEGATIVE_AMOUNT"
    ),

    scenario(
        sample.withColumn(
            "amount_pence", F.lit(None).cast("long")
        ),
        "NULL_AMOUNT"
    ),

    scenario(
        sample.withColumn("currency", F.lit("USD")),
        "INVALID_CURRENCY"
    ),

    scenario(
        sample.withColumn("status", F.lit("UNKNOWN")),
        "INVALID_STATUS"
    ),

    scenario(
        sample.withColumn(
            "account_id", F.lit("NON_EXISTENT_ACCOUNT")
        ),
        "ORPHAN_ACCOUNT"
    ),

    scenario(
        sample.withColumn(
            "ingestion_timestamp",
            F.col("transaction_timestamp")
            - F.expr("INTERVAL 1 HOUR")
        ),
        "INVALID_TIMESTAMP"
    ),

    scenario(
        sample.withColumn(
            "transaction_id", F.lit(None).cast("string")
        ),
        "MISSING_PRIMARY_KEY"
    ),

    scenario(
        sample.unionByName(sample),
        "DUPLICATE_TRANSACTION"
    ),
]

corrupted = scenarios[0]

for df in scenarios[1:]:
    corrupted = corrupted.unionByName(df)

assert corrupted.count() == 9
assert corrupted.select("scenario").distinct().count() == 8

display(
    corrupted.groupBy("scenario")
    .count()
    .orderBy("scenario")
)

print("[PASS] Eight failure scenarios generated")
print("Corrupted test records:", corrupted.count())

# COMMAND ----------

def classify_records(df):
    payload = F.to_json(
        F.struct(*[F.col(c) for c in transactions.columns]),
        options={"ignoreNullFields": "false"}
    )

    account_lookup = accounts.select(
        F.col("account_id").alias("valid_account_id")
    )

    duplicate_window = Window.partitionBy(
        "scenario", "transaction_id"
    )

    checked = (
        df.withColumn("original_payload", payload)
        .join(
            account_lookup,
            df.account_id == account_lookup.valid_account_id,
            "left"
        )
        .withColumn(
            "key_count",
            F.count("*").over(duplicate_window)
        )
    )

    rules = [
        F.when(
            F.col("transaction_id").isNull(),
            F.lit("MISSING_PRIMARY_KEY")
        ),
        F.when(
            F.col("amount_pence").isNull(),
            F.lit("NULL_AMOUNT")
        ),
        F.when(
            F.col("amount_pence") <= 0,
            F.lit("NEGATIVE_AMOUNT")
        ),
        F.when(
            F.col("currency").isNull()
            | (F.col("currency") != "GBP"),
            F.lit("INVALID_CURRENCY")
        ),
        F.when(
            F.col("status").isNull()
            | ~F.col("status").isin(
                "SUCCESS", "FAILED", "PENDING"
            ),
            F.lit("INVALID_STATUS")
        ),
        F.when(
            F.col("valid_account_id").isNull(),
            F.lit("ORPHAN_ACCOUNT")
        ),
        F.when(
            F.col("ingestion_timestamp").isNull()
            | F.col("transaction_timestamp").isNull()
            | (
                F.col("ingestion_timestamp")
                < F.col("transaction_timestamp")
            ),
            F.lit("INVALID_TIMESTAMP")
        ),
        F.when(
            F.col("key_count") > 1,
            F.lit("DUPLICATE_TRANSACTION")
        ),
    ]

    return checked.withColumn(
        "error_codes",
        F.filter(F.array(*rules), lambda x: x.isNotNull())
    )


classified = classify_records(corrupted)

rejected = classified.filter(
    F.size("error_codes") > 0
)

accepted = classified.filter(
    F.size("error_codes") == 0
)

assert rejected.count() == 9
assert accepted.count() == 0

assert rejected.filter(
    ~F.array_contains("error_codes", F.col("scenario"))
).count() == 0

# Stable occurrence numbers preserve duplicate evidence.
evidence_window = Window.partitionBy(
    "scenario", "original_payload"
).orderBy("original_payload")

evidence = (
    rejected
    .withColumn(
        "occurrence",
        F.row_number().over(evidence_window)
    )
    .withColumn(
        "quarantine_id",
        F.sha2(
            F.concat_ws(
                "|",
                F.lit(RUN_ID),
                F.col("scenario"),
                F.col("original_payload"),
                F.col("occurrence").cast("string")
            ),
            256
        )
    )
    .select(
        "quarantine_id",
        F.lit(RUN_ID).alias("run_id"),
        F.lit(BATCH_ID).alias("batch_id"),
        F.lit("transactions").alias("entity"),
        F.col("transaction_id").alias("record_key"),
        "scenario",
        "error_codes",
        "original_payload",
        F.lit("QUARANTINED").alias("status"),
        F.lit(True).alias("synthetic_only"),
        F.current_timestamp().alias("quarantined_at")
    )
)

evidence.createOrReplaceTempView("quarantine_evidence")

def persist_quarantine():
    spark.sql(f"""
        MERGE INTO {QUARANTINE_TABLE} t
        USING quarantine_evidence s
        ON t.quarantine_id = s.quarantine_id
        WHEN NOT MATCHED THEN INSERT *
    """)

persist_quarantine()

stored = spark.table(QUARANTINE_TABLE).filter(
    F.col("run_id") == RUN_ID
)

assert stored.count() == 9

display(
    stored.select(
        "record_key",
        "scenario",
        "error_codes",
        "status"
    ).orderBy("scenario")
)

print("[PASS] All eight failure scenarios detected")
print("[PASS] Nine rejected records persisted")
print("[PASS] Corrupted batch blocked from Bronze")

# COMMAND ----------

# Verify sequential quarantine replay protection.
persist_quarantine()

assert stored.count() == 9
assert stored.select("quarantine_id").distinct().count() == 9

# Export bounded synthetic evidence.
evidence_path = QUARANTINE_ROOT / RUN_ID
evidence_path.mkdir(parents=True, exist_ok=True)

output_file = evidence_path / "rejected_records.jsonl"

# FIX: Explicitly convert Spark Row objects to JSON strings.
rows = stored.orderBy("quarantine_id").collect()

content = "\n".join(
    json.dumps(
        row.asDict(recursive=True),
        default=str,
        ensure_ascii=False,
        sort_keys=True
    )
    for row in rows
) + "\n"

if output_file.exists():
    assert output_file.read_text() == content
else:
    with output_file.open("x", encoding="utf-8") as handle:
        handle.write(content)

exported_records = [
    json.loads(line)
    for line in output_file.read_text().splitlines()
]

assert len(exported_records) == 9

print("[PASS] Quarantine replay protection")
print("[PASS] JSONL evidence exported")

# Positive control: original transactions remain valid.
clean = transactions.withColumn(
    "scenario", F.lit("CLEAN_BASELINE")
)

clean_results = classify_records(clean)

assert clean_results.filter(
    F.size("error_codes") > 0
).count() == 0

print("[PASS] Clean baseline validation")

# Verify original Bronze data remains unchanged.
current_transactions = spark.table(
    "bankops.bronze.transactions"
)

current_count = current_transactions.count()

current_amount = current_transactions.agg(
    F.sum("amount_pence")
).first()[0]

assert current_count == baseline_count
assert current_amount == baseline_amount

assert current_transactions.exceptAll(
    transactions
).limit(1).count() == 0

assert transactions.exceptAll(
    current_transactions
).limit(1).count() == 0

print("[PASS] Bronze count and financial reconciliation")

summary = {
    "phase": "8.8",
    "failure_scenarios_tested": 8,
    "failure_scenarios_detected": (
        stored.select("scenario").distinct().count()
    ),
    "rejected_records": stored.count(),
    "accepted_corrupted_records": accepted.count(),
    "duplicate_quarantine_records": (
        stored.count()
        - stored.select("quarantine_id").distinct().count()
    ),
    "quarantine_replay": "PASS",
    "payload_evidence_export": "PASS",
    "clean_baseline_validation": "PASS",
    "bronze_transaction_count": current_count,
    "financial_difference_pence": (
        current_amount - baseline_amount
    ),
    "bronze_records_modified": 0,
    "status": "PASS",
}

print("=" * 60)
print("BANKOPS AI - ERROR HANDLING AND QUARANTINE")
print("=" * 60)
print(json.dumps(summary, indent=2))
print("\nEvidence:", output_file)
print("[PASS] Phase 8.8 completed")

# COMMAND ----------

