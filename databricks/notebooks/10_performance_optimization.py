# Databricks notebook source
# DBTITLE 1,Capture baseline table metrics
import re
dbutils.widgets.text("catalog", "financial_lakehouse")
CATALOG = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CATALOG):
    raise ValueError("Invalid catalog name")

FACT_TABLE = f"{CATALOG}.gold.fact_transactions"

def get_table_metrics():
    return spark.sql(
        f"DESCRIBE DETAIL {FACT_TABLE}"
    ).select(
        "numFiles",
        "sizeInBytes"
    ).first()

before = get_table_metrics()

print("Files before optimization:", before["numFiles"])

print(
    "Size before optimization (MB):",
    round(before["sizeInBytes"] / 1024**2, 2)
)

# COMMAND ----------

# DBTITLE 1,Capture data integrity metrics
def get_data_metrics():
    return spark.sql(f"""
        SELECT
            COUNT(*) AS total_transactions,
            COUNT(DISTINCT transaction_id)
                AS unique_transactions,
            SUM(amount) AS total_amount,
            SUM(
                CASE WHEN is_fraud THEN 1 ELSE 0 END
            ) AS fraud_count
        FROM {FACT_TABLE}
    """).first()

data_before = get_data_metrics()

display(spark.createDataFrame([data_before]))

# COMMAND ----------

# DBTITLE 1,Run Delta Lake optimization
display(
    spark.sql(f"OPTIMIZE {FACT_TABLE}")
)

# COMMAND ----------

# DBTITLE 1,Compare before and after
after = get_table_metrics()

files_before = before["numFiles"]
files_after = after["numFiles"]

file_reduction_pct = (
    round(
        (files_before - files_after)
        * 100 / files_before,
        2
    )
    if files_before else 0.0
)

results = [
    (
        "Number of files",
        float(files_before),
        float(files_after)
    ),
    (
        "Storage size (MB)",
        round(before["sizeInBytes"] / 1024**2, 2),
        round(after["sizeInBytes"] / 1024**2, 2)
    )
]

display(
    spark.createDataFrame(
        results,
        ["metric", "before_optimization", "after_optimization"]
    )
)

print("File count reduction:", file_reduction_pct, "%")

# COMMAND ----------

# DBTITLE 1,Validate data integrity
data_after = get_data_metrics()

assert data_before == data_after, \
    "Data integrity validation failed"

assert (
    data_after["total_transactions"]
    == data_after["unique_transactions"]
), "Duplicate transaction IDs detected"

display(
    spark.createDataFrame([data_after])
)

print("Optimization data integrity check: PASSED")

# COMMAND ----------

# DBTITLE 1,Examine the Spark execution plan
display(
    spark.sql(f"""
        EXPLAIN FORMATTED
        SELECT
            category_sk,
            COUNT(*) AS transaction_count,
            SUM(amount) AS total_amount
        FROM {FACT_TABLE}
        WHERE date_key BETWEEN 20200101 AND 20201231
        GROUP BY category_sk
    """)
)