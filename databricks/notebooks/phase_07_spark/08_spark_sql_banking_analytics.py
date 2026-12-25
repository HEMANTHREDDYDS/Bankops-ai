# Databricks notebook source
import json
from pathlib import Path
from pyspark.sql import functions as F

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
print("Total records:", manifest["total_records"])

print("[PASS] Spark SQL environment initialized")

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

    view_name = f"vw_{entity}"

    df.createOrReplaceTempView(view_name)

    print(f"[PASS] Created {view_name}")

assert len(banking_dfs) == 8

print("\n[PASS] All banking SQL views created")

# COMMAND ----------

successful_sql = spark.sql("""
    SELECT
        transaction_id,
        account_id,
        transaction_type,
        amount_pence,
        CAST(
            amount_pence / 100.00
            AS DECIMAL(24,2)
        ) AS amount_gbp,
        status
    FROM vw_transactions
    WHERE status = 'SUCCESS'
""")

display(successful_sql.limit(10))

assert successful_sql.count() == 9183

print("Successful transactions:", successful_sql.count())

print("[PASS] SQL filtering validated")

# COMMAND ----------

sql_kpis = spark.sql("""
    SELECT
        COUNT(*) AS total_transactions,

        SUM(
            CASE WHEN status = 'SUCCESS'
            THEN 1 ELSE 0 END
        ) AS successful_transactions,

        SUM(
            CASE WHEN status = 'FAILED'
            THEN 1 ELSE 0 END
        ) AS failed_transactions,

        SUM(
            CASE WHEN status = 'PENDING'
            THEN 1 ELSE 0 END
        ) AS pending_transactions,

        COUNT(DISTINCT account_id)
            AS transacting_accounts,

        SUM(amount_pence)
            AS gross_attempted_amount_pence,

        CAST(
            SUM(amount_pence) / 100.00
            AS DECIMAL(24,2)
        ) AS gross_attempted_amount_gbp,

        ROUND(
            100.0 * SUM(
                CASE WHEN status = 'SUCCESS'
                THEN 1 ELSE 0 END
            ) / COUNT(*),
            2
        ) AS success_rate_percent

    FROM vw_transactions
""")

display(sql_kpis)

print("[PASS] SQL banking KPIs calculated")

# COMMAND ----------

classified_transactions = spark.sql("""
    SELECT
        transaction_id,
        account_id,
        amount_pence,

        CAST(
            amount_pence / 100.00
            AS DECIMAL(24,2)
        ) AS amount_gbp,

        CASE
            WHEN amount_pence < 10000
                THEN 'LOW'

            WHEN amount_pence < 100000
                THEN 'MEDIUM'

            WHEN amount_pence < 1000000
                THEN 'HIGH'

            ELSE 'VERY_HIGH'

        END AS amount_band,

        status

    FROM vw_transactions
""")

classified_transactions.createOrReplaceTempView(
    "vw_classified_transactions"
)

display(classified_transactions.limit(20))

assert classified_transactions.count() == 10000

print("[PASS] SQL transaction classification completed")

# COMMAND ----------

active_accounts = spark.sql("""
    SELECT
        account_id,

        COUNT(*) AS transaction_count,

        SUM(amount_pence)
            AS total_amount_pence,

        CAST(
            SUM(amount_pence) / 100.00
            AS DECIMAL(24,2)
        ) AS total_amount_gbp

    FROM vw_transactions

    WHERE status = 'SUCCESS'

    GROUP BY account_id

    HAVING COUNT(*) >= 10

    ORDER BY
        transaction_count DESC,
        account_id
""")

display(active_accounts.limit(20))

print(
    "High-activity accounts:",
    active_accounts.count()
)

assert active_accounts.filter(
    F.col("transaction_count") < 10
).count() == 0

print("[PASS] GROUP BY and HAVING validated")

# COMMAND ----------

daily_transactions = spark.sql("""
    SELECT
        CAST(
            transaction_timestamp AS DATE
        ) AS transaction_date,

        COUNT(*) AS total_transactions,

        SUM(
            CASE WHEN status = 'SUCCESS'
            THEN 1 ELSE 0 END
        ) AS successful_transactions,

        SUM(
            CASE WHEN status = 'FAILED'
            THEN 1 ELSE 0 END
        ) AS failed_transactions,

        SUM(amount_pence)
            AS gross_attempted_amount_pence,

        CAST(
            SUM(amount_pence) / 100.00
            AS DECIMAL(24,2)
        ) AS gross_attempted_amount_gbp

    FROM vw_transactions

    GROUP BY CAST(
        transaction_timestamp AS DATE
    )

    ORDER BY transaction_date
""")

display(daily_transactions)

daily_record_count = daily_transactions.agg(
    F.sum("total_transactions")
).first()[0]

assert daily_record_count == 10000

print("Reconciled daily records:", daily_record_count)

print("[PASS] Daily banking analytics validated")

# COMMAND ----------

monthly_transactions = spark.sql("""
    WITH monthly_activity AS (

        SELECT
            DATE_TRUNC(
                'MONTH',
                transaction_timestamp
            ) AS transaction_month,

            COUNT(*) AS total_transactions,

            SUM(
                CASE WHEN status = 'SUCCESS'
                THEN 1 ELSE 0 END
            ) AS successful_transactions,

            SUM(
                CASE WHEN status = 'FAILED'
                THEN 1 ELSE 0 END
            ) AS failed_transactions,

            SUM(amount_pence)
                AS gross_attempted_amount_pence

        FROM vw_transactions

        GROUP BY DATE_TRUNC(
            'MONTH',
            transaction_timestamp
        )
    )

    SELECT
        transaction_month,
        total_transactions,
        successful_transactions,
        failed_transactions,

        ROUND(
            successful_transactions * 100.0
            / total_transactions,
            2
        ) AS success_rate_percent,

        gross_attempted_amount_pence,

        CAST(
            gross_attempted_amount_pence / 100.00
            AS DECIMAL(24,2)
        ) AS gross_attempted_amount_gbp

    FROM monthly_activity

    ORDER BY transaction_month
""")

display(monthly_transactions)

assert monthly_transactions.agg(
    F.sum("total_transactions")
).first()[0] == 10000

print("[PASS] Monthly banking analytics validated")

# COMMAND ----------

channel_monitoring = spark.sql("""
    WITH channel_metrics AS (

        SELECT
            channel,

            COUNT(*) AS total_transactions,

            SUM(
                CASE WHEN status = 'FAILED'
                THEN 1 ELSE 0 END
            ) AS failed_transactions

        FROM vw_transactions

        GROUP BY channel
    )

    SELECT
        channel,
        total_transactions,
        failed_transactions,

        ROUND(
            failed_transactions * 100.0
            / total_transactions,
            2
        ) AS failure_rate_percent,

        CASE
            WHEN failed_transactions * 100.0
                 / total_transactions >= 10
                THEN 'CRITICAL'

            WHEN failed_transactions * 100.0
                 / total_transactions >= 5
                THEN 'WARNING'

            ELSE 'HEALTHY'

        END AS operational_status

    FROM channel_metrics

    ORDER BY failure_rate_percent DESC
""")

display(channel_monitoring)

assert channel_monitoring.agg(
    F.sum("total_transactions")
).first()[0] == 10000

assert channel_monitoring.agg(
    F.sum("failed_transactions")
).first()[0] == 709

print("[PASS] Channel monitoring validated")

# COMMAND ----------

sql_result = spark.sql("""
    SELECT
        account_id,
        COUNT(*) AS transaction_count,
        SUM(amount_pence) AS total_pence

    FROM vw_transactions

    WHERE status = 'SUCCESS'

    GROUP BY account_id
""")

pyspark_result = (
    banking_dfs["transactions"]
    .filter(F.col("status") == "SUCCESS")
    .groupBy("account_id")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_pence").alias("total_pence")
    )
)

print("=" * 60)
print("SPARK SQL EXECUTION PLAN")
print("=" * 60)

sql_result.explain(mode="formatted")

print("=" * 60)
print("PYSPARK EXECUTION PLAN")
print("=" * 60)

pyspark_result.explain(mode="formatted")

# COMMAND ----------

sql_only_records = sql_result.exceptAll(
    pyspark_result
).count()

pyspark_only_records = pyspark_result.exceptAll(
    sql_result
).count()

sql_total = sql_result.agg(
    F.sum("total_pence")
).first()[0]

pyspark_total = pyspark_result.agg(
    F.sum("total_pence")
).first()[0]

financial_difference = sql_total - pyspark_total

print("SQL-only records:", sql_only_records)
print("PySpark-only records:", pyspark_only_records)

print("SQL financial total:", sql_total)
print("PySpark financial total:", pyspark_total)

print("Financial difference:", financial_difference)

assert sql_only_records == 0
assert pyspark_only_records == 0
assert financial_difference == 0

assert sql_total == 416172343

print("[PASS] SQL and PySpark reconciliation validated")

# COMMAND ----------

kpi_result = sql_kpis.first().asDict()

assert len(banking_dfs) == 8

assert kpi_result["total_transactions"] == 10000

assert kpi_result["successful_transactions"] == 9183

assert kpi_result["failed_transactions"] == 709

assert kpi_result["pending_transactions"] == 108

assert kpi_result["transacting_accounts"] == 1660

assert (
    kpi_result["gross_attempted_amount_pence"]
    == 497476727
)

assert daily_record_count == 10000

assert sql_only_records == 0
assert pyspark_only_records == 0
assert financial_difference == 0

print("=" * 65)
print("BANKOPS AI - SPARK SQL BANKING ANALYTICS")
print("=" * 65)

for key, value in kpi_result.items():
    print(f"{key}: {value}")

print("\nTemporary SQL views: PASS")
print("SQL filtering: PASS")
print("Conditional aggregation: PASS")
print("Transaction classification: PASS")
print("GROUP BY and HAVING: PASS")
print("Daily analytics: PASS")
print("Monthly analytics: PASS")
print("Channel monitoring: PASS")
print("SQL and PySpark reconciliation: PASS")

print("\n[PASS] Phase 7.6 completed")

# COMMAND ----------

