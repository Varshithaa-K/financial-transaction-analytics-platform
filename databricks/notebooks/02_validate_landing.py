# Databricks notebook source
# DBTITLE 1,Configuration
import re
dbutils.widgets.text("catalog", "financial_lakehouse")
CATALOG = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CATALOG):
    raise ValueError("Invalid catalog name")

dbutils.widgets.text("snapshot_id", "")
SNAPSHOT_ID = dbutils.widgets.get("snapshot_id")
if not re.fullmatch(r"[0-9]{8}T[0-9]{6}Z_[0-9a-f]{8}", SNAPSHOT_ID):
    raise ValueError("Supply the snapshot_id from the extraction manifest")

LANDING_PATH = (
    f"/Volumes/{CATALOG}/landing/"
    f"historical_files/{SNAPSHOT_ID}"
)

print(LANDING_PATH)

# COMMAND ----------

# DBTITLE 1,Verify uploaded files
display(dbutils.fs.ls(LANDING_PATH))

# COMMAND ----------

# DBTITLE 1,Read the extraction manifest
import json

manifest = json.loads(
    dbutils.fs.head(
        f"{LANDING_PATH}/manifest.json",
        100000
    )
)

print(json.dumps(manifest, indent=4))

# COMMAND ----------

# DBTITLE 1,Read the Parquet files
cardholders_df = spark.read.parquet(
    f"{LANDING_PATH}/cardholders.parquet"
)

merchants_df = spark.read.parquet(
    f"{LANDING_PATH}/merchants.parquet"
)

transactions_df = spark.read.parquet(
    f"{LANDING_PATH}/transactions.parquet"
)

# COMMAND ----------

# DBTITLE 1,Verify schemas
print("CARDHOLDERS SCHEMA")
cardholders_df.printSchema()

print("MERCHANTS SCHEMA")
merchants_df.printSchema()

print("TRANSACTIONS SCHEMA")
transactions_df.printSchema()

# COMMAND ----------

# DBTITLE 1,Reconcile Databricks with PostgreSQL
from decimal import Decimal
from pyspark.sql import functions as F


transaction_metrics = transactions_df.agg(

    F.count("*").alias("row_count"),

    F.countDistinct("transaction_id")
    .alias("unique_transaction_ids"),

    F.sum("amount").alias("total_amount"),

    F.sum(
        F.when(F.col("is_fraud") == True, 1)
        .otherwise(0)
    ).alias("fraud_count")

).first()


actual_metrics = {
    "cardholders": cardholders_df.count(),
    "merchants": merchants_df.count(),
    "transactions": transaction_metrics["row_count"]
}


expected_metrics = {
    table_name: details["row_count"]
    for table_name, details
    in manifest["source_metrics"].items()
}


validation_results = []

for table_name, expected in expected_metrics.items():

    actual = actual_metrics[table_name]

    status = "PASS" if actual == expected else "FAIL"

    validation_results.append(
        (table_name, expected, actual, status)
    )


validation_df = spark.createDataFrame(
    validation_results,
    ["table_name", "expected_count", "actual_count", "status"]
)

display(validation_df)


assert actual_metrics == expected_metrics


source_tx = manifest["source_metrics"]["transactions"]

assert (
    transaction_metrics["unique_transaction_ids"]
    == source_tx["unique_transaction_ids"]
)

assert (
    transaction_metrics["total_amount"]
    == Decimal(source_tx["total_amount"])
)

assert (
    transaction_metrics["fraud_count"]
    == source_tx["fraud_count"]
)


print("All landing validation checks passed.")

print(
    "Total transaction amount:",
    transaction_metrics["total_amount"]
)

print(
    "Fraud transactions:",
    transaction_metrics["fraud_count"]
)