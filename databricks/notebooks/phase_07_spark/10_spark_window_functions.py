# Databricks notebook source
import json

from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("USE CATALOG bankops")
spark.sql("USE SCHEMA bronze")
spark.sql("SET TIME ZONE 'UTC'")

BATCH_ID = "20261225T085103_b414d159a1a9"

BATCH_PATH = Path(
    "/Volumes/bankops/bronze/landing/development"
) / BATCH_ID

assert (BATCH_PATH / "_SUCCESS").is_file()

manifest = json.loads(
    (BATCH_PATH / "manifest.json").read_text()
)

print("Spark version:", spark.version)
print("Batch ID:", BATCH_ID)
print("Source records:", manifest["total_records"])

print("[PASS] Environment initialized")

# COMMAND ----------

banking_dfs = {}

for entry in manifest["files"]:

    entity = entry["entity"]

    schema = spark.table(
        f"bankops.bronze.{entity}"
    ).schema

    path = str(
        BATCH_PATH / entry["relative_path"]
    )

    reader = (
        spark.read
        .schema(schema)
        .option("mode", "FAILFAST")
    )

    if entry["format"] == "csv":

        df = (
            reader
            .option("header", True)
            .option("enforceSchema", False)
            .csv(path)
        )

    elif entry["format"] == "jsonl":

        df = reader.json(path)

    else:
        raise ValueError("Unsupported file format")

    banking_dfs[entity] = df

transactions = banking_dfs["transactions"]
accounts = banking_dfs["accounts"]
customers = banking_dfs["customers"]

assert len(banking_dfs) == 8
assert transactions.count() == 10000
assert accounts.count() == 2000

print("Banking entities:", len(banking_dfs))
print("Transactions:", transactions.count())
print("Accounts:", accounts.count())

print("[PASS] Banking DataFrames loaded")

# COMMAND ----------

latest_transaction_window = (
    Window
    .partitionBy("account_id")
    .orderBy(
        F.col("transaction_timestamp").desc(),
        F.col("transaction_id").desc()
    )
)

numbered_transactions = transactions.withColumn(
    "row_number",
    F.row_number().over(
        latest_transaction_window
    )
)

latest_transactions = numbered_transactions.filter(
    F.col("row_number") == 1
)

display(
    latest_transactions.select(
        "account_id",
        "transaction_id",
        "transaction_timestamp",
        "amount_pence",
        "row_number"
    ).limit(20)
)

latest_count = latest_transactions.count()

assert latest_count == 1660

assert (
    latest_transactions
    .select("account_id")
    .distinct()
    .count()
) == latest_count

print("Original transactions:", transactions.count())
print("Latest transactions:", latest_count)

print("[PASS] ROW_NUMBER validated")

# COMMAND ----------

amount_ranking_window = (
    Window
    .partitionBy("account_id")
    .orderBy(F.col("amount_pence").desc())
)

ranked_transactions = (
    transactions

    .withColumn(
        "amount_rank",
        F.rank().over(amount_ranking_window)
    )

    .withColumn(
        "amount_dense_rank",
        F.dense_rank().over(
            amount_ranking_window
        )
    )
)

display(
    ranked_transactions.select(
        "account_id",
        "transaction_id",
        "amount_pence",
        "amount_rank",
        "amount_dense_rank"
    ).orderBy(
        "account_id",
        "amount_rank",
        "transaction_id"
    ).limit(30)
)

assert ranked_transactions.count() == 10000

print("[PASS] Transaction ranking completed")

# COMMAND ----------

ranking_demo = spark.createDataFrame(
    [
        ("TXN001", 100000),
        ("TXN002", 80000),
        ("TXN003", 80000),
        ("TXN004", 50000),
        ("TXN005", 20000),
    ],
    ["transaction_id", "amount_pence"]
).withColumn(
    "account_id",
    F.lit("DEMO_ACCOUNT")
)

rank_window = Window.partitionBy(
    "account_id"
).orderBy(
    F.col("amount_pence").desc()
)

row_window = Window.partitionBy(
    "account_id"
).orderBy(
    F.col("amount_pence").desc(),
    F.col("transaction_id")
)

ranking_demo_result = (
    ranking_demo

    .withColumn(
        "row_number",
        F.row_number().over(row_window)
    )

    .withColumn(
        "rank",
        F.rank().over(rank_window)
    )

    .withColumn(
        "dense_rank",
        F.dense_rank().over(rank_window)
    )

    .orderBy("row_number")
)

display(ranking_demo_result)

ranking_rows = ranking_demo_result.collect()

assert [r["row_number"] for r in ranking_rows] == [
    1, 2, 3, 4, 5
]

assert [r["rank"] for r in ranking_rows] == [
    1, 2, 2, 4, 5
]

assert [r["dense_rank"] for r in ranking_rows] == [
    1, 2, 2, 3, 4
]

print("[PASS] Ranking behaviour independently validated")

# COMMAND ----------

chronological_window = (
    Window
    .partitionBy("account_id")
    .orderBy(
        "transaction_timestamp",
        "transaction_id"
    )
)

transaction_sequence = (
    transactions

    .withColumn(
        "previous_amount_pence",
        F.lag("amount_pence", 1).over(
            chronological_window
        )
    )

    .withColumn(
        "next_amount_pence",
        F.lead("amount_pence", 1).over(
            chronological_window
        )
    )

    .withColumn(
        "previous_transaction_timestamp",
        F.lag("transaction_timestamp", 1).over(
            chronological_window
        )
    )

    .withColumn(
        "next_transaction_timestamp",
        F.lead("transaction_timestamp", 1).over(
            chronological_window
        )
    )
)

display(
    transaction_sequence.select(
        "account_id",
        "transaction_id",
        "transaction_timestamp",
        "previous_amount_pence",
        "amount_pence",
        "next_amount_pence"
    ).orderBy(
        "account_id",
        "transaction_timestamp",
        "transaction_id"
    ).limit(30)
)

first_transaction_count = transaction_sequence.filter(
    F.col("previous_amount_pence").isNull()
).count()

last_transaction_count = transaction_sequence.filter(
    F.col("next_amount_pence").isNull()
).count()

assert first_transaction_count == 1660
assert last_transaction_count == 1660

print("First transactions:", first_transaction_count)
print("Last transactions:", last_transaction_count)

print("[PASS] LAG and LEAD validated")

# COMMAND ----------

transaction_features = (
    transaction_sequence

    .withColumn(
        "seconds_since_previous_transaction",

        F.col("transaction_timestamp").cast("long")
        -
        F.col(
            "previous_transaction_timestamp"
        ).cast("long")
    )

    .withColumn(
        "amount_change_pence",

        F.col("amount_pence")
        -
        F.col("previous_amount_pence")
    )
)

display(
    transaction_features.select(
        "account_id",
        "transaction_id",
        "amount_pence",
        "previous_amount_pence",
        "amount_change_pence",
        "seconds_since_previous_transaction"
    ).limit(20)
)

invalid_time_differences = transaction_features.filter(
    F.col("seconds_since_previous_transaction") < 0
).count()

assert invalid_time_differences == 0

print("Invalid time differences:", invalid_time_differences)

print("[PASS] Transaction sequence features validated")

# COMMAND ----------

balance_transactions = transactions.withColumn(
    "signed_amount_pence",

    F.when(
        (F.col("status") == "SUCCESS")
        & (F.col("direction") == "CREDIT"),

        F.col("amount_pence")
    )

    .when(
        (F.col("status") == "SUCCESS")
        & (F.col("direction") == "DEBIT"),

        -F.col("amount_pence")
    )

    .otherwise(F.lit(0))
)

display(
    balance_transactions.select(
        "transaction_id",
        "account_id",
        "direction",
        "status",
        "amount_pence",
        "signed_amount_pence"
    ).limit(20)
)

invalid_postings = balance_transactions.filter(
    (F.col("status") != "SUCCESS")
    & (F.col("signed_amount_pence") != 0)
).count()

assert invalid_postings == 0

print("[PASS] Signed financial amounts validated")

# COMMAND ----------

running_balance_window = (
    Window
    .partitionBy("account_id")
    .orderBy(
        "transaction_timestamp",
        "transaction_id"
    )
    .rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow
    )
)

running_balances = (
    balance_transactions

    .join(
        accounts.select(
            "account_id",
            "opening_balance_pence"
        ),
        on="account_id",
        how="inner"
    )

    .withColumn(
        "cumulative_net_amount_pence",

        F.sum("signed_amount_pence").over(
            running_balance_window
        )
    )

    .withColumn(
        "running_balance_pence",

        F.col("opening_balance_pence")
        +
        F.col("cumulative_net_amount_pence")
    )

    .withColumn(
        "running_balance_gbp",

        (
            F.col("running_balance_pence")
            .cast("decimal(24,2)") / 100
        ).cast("decimal(24,2)")
    )
)

display(
    running_balances.select(
        "account_id",
        "transaction_timestamp",
        "transaction_id",
        "opening_balance_pence",
        "signed_amount_pence",
        "running_balance_gbp"
    ).orderBy(
        "account_id",
        "transaction_timestamp",
        "transaction_id"
    ).limit(30)
)

assert running_balances.count() == 10000

print("[PASS] Running account balances calculated")

# COMMAND ----------

account_net_movements = balance_transactions.groupBy(
    "account_id"
).agg(
    F.sum("signed_amount_pence").alias(
        "net_movement_pence"
    )
)

expected_closing_balances = (
    accounts.select(
        "account_id",
        "opening_balance_pence"
    )

    .join(
        account_net_movements,
        on="account_id",
        how="left"
    )

    .fillna({"net_movement_pence": 0})

    .withColumn(
        "expected_closing_balance_pence",

        F.col("opening_balance_pence")
        +
        F.col("net_movement_pence")
    )
)

latest_balance_window = (
    Window
    .partitionBy("account_id")
    .orderBy(
        F.col("transaction_timestamp").desc(),
        F.col("transaction_id").desc()
    )
)

latest_running_balances = (
    running_balances

    .withColumn(
        "balance_row_number",

        F.row_number().over(
            latest_balance_window
        )
    )

    .filter(F.col("balance_row_number") == 1)

    .select(
        "account_id",
        "running_balance_pence"
    )
)

closing_reconciliation = (
    expected_closing_balances

    .join(
        latest_running_balances,
        on="account_id",
        how="left"
    )

    .withColumn(
        "actual_closing_balance_pence",

        F.coalesce(
            F.col("running_balance_pence"),
            F.col("opening_balance_pence")
        )
    )

    .withColumn(
        "balance_difference_pence",

        F.col("expected_closing_balance_pence")
        -
        F.col("actual_closing_balance_pence")
    )
)

balance_mismatch_count = closing_reconciliation.filter(
    F.col("balance_difference_pence") != 0
).count()

closing_balance_metrics = closing_reconciliation.agg(
    F.count("*").alias("total_accounts"),

    F.sum("opening_balance_pence").alias(
        "total_opening_balance_pence"
    ),

    F.sum("net_movement_pence").alias(
        "total_net_movement_pence"
    ),

    F.sum("actual_closing_balance_pence").alias(
        "total_closing_balance_pence"
    ),

    F.sum("balance_difference_pence").alias(
        "total_difference_pence"
    )
).first().asDict()

for key, value in closing_balance_metrics.items():
    print(f"{key}: {value}")

print("Account balance mismatches:", balance_mismatch_count)

assert closing_balance_metrics["total_accounts"] == 2000

assert balance_mismatch_count == 0

assert closing_balance_metrics["total_difference_pence"] == 0

assert (
    closing_balance_metrics["total_opening_balance_pence"]
    +
    closing_balance_metrics["total_net_movement_pence"]
    ==
    closing_balance_metrics["total_closing_balance_pence"]
)

print("[PASS] Closing balance reconciliation validated")

# COMMAND ----------

historical_window = (
    Window
    .partitionBy("account_id")
    .orderBy(
        "transaction_timestamp",
        "transaction_id"
    )
    .rowsBetween(-5, -1)
)

rolling_features = (
    transactions

    .withColumn(
        "previous_5_transaction_count",

        F.count("amount_pence").over(
            historical_window
        )
    )

    .withColumn(
        "previous_5_average_pence",

        F.avg("amount_pence").over(
            historical_window
        )
    )

    .withColumn(
        "previous_5_maximum_pence",

        F.max("amount_pence").over(
            historical_window
        )
    )

    .withColumn(
        "amount_to_historical_average_ratio",

        F.when(
            F.col("previous_5_average_pence") > 0,

            F.col("amount_pence")
            /
            F.col("previous_5_average_pence")
        )
    )
)

display(
    rolling_features.select(
        "account_id",
        "transaction_id",
        "amount_pence",
        "previous_5_transaction_count",
        "previous_5_average_pence",
        "amount_to_historical_average_ratio"
    ).limit(30)
)

assert rolling_features.count() == 10000

assert rolling_features.filter(
    F.col("previous_5_transaction_count") > 5
).count() == 0

print("[PASS] Historical rolling features validated")

# COMMAND ----------

velocity_window = (
    Window
    .partitionBy("account_id")
    .orderBy(
        F.col("transaction_timestamp").cast("long")
    )
    .rangeBetween(-600, 0)
)

velocity_features = (
    transactions

    .withColumn(
        "transactions_last_10_minutes",

        F.count("*").over(
            velocity_window
        )
    )

    .withColumn(
        "amount_last_10_minutes_pence",

        F.sum("amount_pence").over(
            velocity_window
        )
    )
)

display(
    velocity_features.select(
        "account_id",
        "transaction_id",
        "transaction_timestamp",
        "amount_pence",
        "transactions_last_10_minutes",
        "amount_last_10_minutes_pence"
    ).orderBy(
        F.col(
            "transactions_last_10_minutes"
        ).desc()
    ).limit(20)
)

assert velocity_features.count() == 10000

assert velocity_features.filter(
    F.col("transactions_last_10_minutes") < 1
).count() == 0

print("[PASS] Transaction velocity features validated")

# COMMAND ----------

anomaly_features = rolling_features.withColumn(
    "anomaly_indicator",

    F.when(
        (
            F.col("previous_5_transaction_count") >= 3
        )
        &
        (
            F.col(
                "amount_to_historical_average_ratio"
            ) >= 5
        ),

        F.lit("UNUSUAL_AMOUNT")
    )

    .otherwise(F.lit("NORMAL"))
)

anomaly_candidates = anomaly_features.filter(
    F.col("anomaly_indicator") == "UNUSUAL_AMOUNT"
)

display(
    anomaly_candidates.select(
        "account_id",
        "transaction_id",
        "amount_pence",
        "previous_5_average_pence",
        "amount_to_historical_average_ratio",
        "anomaly_indicator"
    ).orderBy(
        F.col(
            "amount_to_historical_average_ratio"
        ).desc()
    ).limit(20)
)

anomaly_count = anomaly_candidates.count()

print("Total transactions:", transactions.count())
print("Unusual amount candidates:", anomaly_count)

assert anomaly_features.count() == 10000

print("[PASS] Rule-based anomaly screening completed")

# COMMAND ----------

anomaly_demo = spark.createDataFrame(
    [
        ("DEMO_ACC", 1, 10000),
        ("DEMO_ACC", 2, 12000),
        ("DEMO_ACC", 3, 8000),
        ("DEMO_ACC", 4, 11000),
        ("DEMO_ACC", 5, 9000),
        ("DEMO_ACC", 6, 100000),
    ],
    [
        "account_id",
        "transaction_sequence",
        "amount_pence"
    ]
)

demo_history_window = (
    Window
    .partitionBy("account_id")
    .orderBy("transaction_sequence")
    .rowsBetween(-5, -1)
)

anomaly_demo_result = (
    anomaly_demo

    .withColumn(
        "historical_count",
        F.count("amount_pence").over(
            demo_history_window
        )
    )

    .withColumn(
        "historical_average",
        F.avg("amount_pence").over(
            demo_history_window
        )
    )

    .withColumn(
        "amount_ratio",

        F.when(
            F.col("historical_average") > 0,

            F.col("amount_pence")
            /
            F.col("historical_average")
        )
    )

    .withColumn(
        "is_anomaly",

        F.when(
            (F.col("historical_count") >= 3)
            &
            (F.col("amount_ratio") >= 5),

            True
        ).otherwise(False)
    )
)

display(
    anomaly_demo_result.orderBy(
        "transaction_sequence"
    )
)

detected_demo_anomalies = anomaly_demo_result.filter(
    F.col("is_anomaly")
)

demo_anomaly_count = detected_demo_anomalies.count()

assert demo_anomaly_count == 1

detected_demo_record = detected_demo_anomalies.first()

assert detected_demo_record["transaction_sequence"] == 6

assert detected_demo_record["amount_ratio"] == 10.0

print("Injected anomalies: 1")
print("Detected anomalies:", demo_anomaly_count)

print(
    "Anomaly amount ratio:",
    detected_demo_record["amount_ratio"]
)

print("[PASS] Controlled anomaly experiment validated")

# COMMAND ----------

assert latest_count == 1660

assert ranked_transactions.count() == 10000

assert first_transaction_count == 1660
assert last_transaction_count == 1660

assert invalid_time_differences == 0
assert invalid_postings == 0

assert running_balances.count() == 10000

assert balance_mismatch_count == 0

assert closing_balance_metrics["total_accounts"] == 2000

assert closing_balance_metrics["total_difference_pence"] == 0

assert rolling_features.count() == 10000
assert velocity_features.count() == 10000

assert demo_anomaly_count == 1

print("=" * 65)
print("BANKOPS AI - SPARK WINDOW FUNCTIONS")
print("=" * 65)

print("Banking entities:", len(banking_dfs))
print("Original transactions:", transactions.count())
print("Latest account transactions:", latest_count)
print("Accounts reconciled:", 2000)
print("Account balance mismatches:", balance_mismatch_count)

print(
    "Opening balance (pence):",
    closing_balance_metrics[
        "total_opening_balance_pence"
    ]
)

print(
    "Closing balance (pence):",
    closing_balance_metrics[
        "total_closing_balance_pence"
    ]
)

print(
    "Financial difference (pence):",
    closing_balance_metrics[
        "total_difference_pence"
    ]
)

print("Unusual amount candidates:", anomaly_count)
print("Injected anomalies detected:", demo_anomaly_count)

print("\nROW_NUMBER: PASS")
print("RANK and DENSE_RANK: PASS")
print("LAG and LEAD: PASS")
print("Transaction sequence features: PASS")
print("Running account balances: PASS")
print("Closing balance reconciliation: PASS")
print("Historical rolling windows: PASS")
print("Time-based rolling windows: PASS")
print("Transaction velocity: PASS")
print("Anomaly screening: PASS")
print("Controlled anomaly detection: PASS")

print("\n[PASS] Phase 7.8 completed")

# COMMAND ----------

