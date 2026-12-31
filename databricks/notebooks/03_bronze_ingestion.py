# Databricks notebook source
# DBTITLE 1,Configure paths
import json

from decimal import Decimal
from pyspark.sql import functions as F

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

CHECKPOINT_ROOT = (
    f"/Volumes/{CATALOG}/landing/"
    f"checkpoints/bronze/historical/{SNAPSHOT_ID}"
)

manifest = json.loads(
    dbutils.fs.head(
        f"{LANDING_PATH}/manifest.json",
        100000
    )
)

print("Landing path:", LANDING_PATH)
print("Checkpoint root:", CHECKPOINT_ROOT)

# COMMAND ----------

# DBTITLE 1,Define explicit schemas
TABLE_SCHEMAS = {

    "cardholders": """
        card_token STRING,
        city STRING,
        state STRING,
        occupation STRING,
        first_seen_at TIMESTAMP_NTZ,
        last_seen_at TIMESTAMP_NTZ,
        updated_at TIMESTAMP
    """,

    "merchants": """
        merchant_key STRING,
        merchant_name STRING,
        first_seen_at TIMESTAMP_NTZ,
        last_seen_at TIMESTAMP_NTZ,
        updated_at TIMESTAMP
    """,

    "transactions": """
        transaction_id STRING,
        card_token STRING,
        merchant_key STRING,
        transaction_category STRING,
        amount DECIMAL(18, 2),
        is_fraud BOOLEAN,
        transaction_timestamp TIMESTAMP_NTZ,
        source_file STRING,
        source_row_number BIGINT,
        ingested_at TIMESTAMP
    """
}


TABLE_KEYS = {
    "cardholders": "card_token",
    "merchants": "merchant_key",
    "transactions": "transaction_id"
}

# COMMAND ----------

# DBTITLE 1,Implement Auto Loader
def ingest_bronze(table_name):

    target_table = f"{CATALOG}.bronze.{table_name}"

    checkpoint_path = (
        f"{CHECKPOINT_ROOT}/{table_name}/state"
    )

    schema_path = (
        f"{CHECKPOINT_ROOT}/{table_name}/schema"
    )

    print(f"Starting ingestion: {table_name}")

    source_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("pathGlobFilter", f"{table_name}.parquet")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(TABLE_SCHEMAS[table_name])
        .load(LANDING_PATH)
    )

    bronze_df = (
        source_df
        .select(
            "*",
            F.col("_metadata.file_path")
            .alias("_source_file_path"),

            F.col("_metadata.file_name")
            .alias("_source_file_name"),

            F.col("_metadata.file_modification_time")
            .alias("_source_file_modified_at")
        )
        .withColumn(
            "_bronze_ingested_at",
            F.current_timestamp()
        )
        .withColumn(
            "_source_system",
            F.lit("postgresql")
        )
        .withColumn(
            "_snapshot_id",
            F.lit(SNAPSHOT_ID)
        )
    )

    query = (
        bronze_df.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            checkpoint_path
        )
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    query.awaitTermination()

    print(f"Completed ingestion: {target_table}")

# COMMAND ----------

# DBTITLE 1,Execute the ingestion
for table_name in TABLE_SCHEMAS:

    ingest_bronze(table_name)

# COMMAND ----------

# DBTITLE 1,Validate Bronze record counts and uniqueness
def validate_bronze():

    validation_results = []

    for table_name, key_column in TABLE_KEYS.items():

        df = spark.table(
            f"{CATALOG}.bronze.{table_name}"
        )

        metrics = df.agg(

            F.count("*")
            .alias("row_count"),

            F.countDistinct(key_column)
            .alias("unique_keys"),

            F.count("_rescued_data")
            .alias("rescued_records")

        ).first()

        expected_count = (
            manifest["source_metrics"]
            [table_name]["row_count"]
        )

        actual_count = metrics["row_count"]

        duplicate_or_null_keys = (
            actual_count - metrics["unique_keys"]
        )

        rescued_records = metrics["rescued_records"]

        status = (
            "PASS"
            if actual_count == expected_count
            and duplicate_or_null_keys == 0
            and rescued_records == 0
            else "FAIL"
        )

        validation_results.append((
            table_name,
            expected_count,
            actual_count,
            duplicate_or_null_keys,
            rescued_records,
            status
        ))

    validation_df = spark.createDataFrame(
        validation_results,
        [
            "table_name",
            "expected_count",
            "actual_count",
            "duplicate_or_null_keys",
            "rescued_records",
            "status"
        ]
    )

    display(validation_df)

    assert all(
        record[-1] == "PASS"
        for record in validation_results
    ), "Bronze validation failed"

    print("Bronze validation completed successfully.")


validate_bronze()

# COMMAND ----------

# DBTITLE 1,Reconcile transaction metrics
bronze_transactions = spark.table(
    f"{CATALOG}.bronze.transactions"
)

metrics = bronze_transactions.agg(

    F.count("*").alias("transaction_count"),

    F.sum("amount").alias("total_amount"),

    F.sum(
        F.when(F.col("is_fraud"), 1)
        .otherwise(0)
    ).alias("fraud_count")

)

display(metrics)

result = metrics.first()

source = manifest["source_metrics"]["transactions"]

assert result["transaction_count"] == source["row_count"]

assert result["total_amount"] == Decimal(
    source["total_amount"]
)

assert result["fraud_count"] == source["fraud_count"]

print("Bronze transaction reconciliation passed.")

# COMMAND ----------

# DBTITLE 1,Validate ingestion metadata
display(
    bronze_transactions.select(
        "transaction_id",
        "transaction_timestamp",
        "_source_system",
        "_source_file_name",
        "_source_file_path",
        "_snapshot_id",
        "_bronze_ingested_at",
        "_rescued_data"
    ).limit(10)
)

# COMMAND ----------

# DBTITLE 1,Test idempotency
print("Starting idempotency test")

for table_name in TABLE_SCHEMAS:

    ingest_bronze(table_name)


validate_bronze()

print(
    "Idempotency test passed: "
    "no duplicate historical records created."
)

# COMMAND ----------

# DBTITLE 1,Verify Delta table properties
display(
    spark.sql(f"""
        DESCRIBE DETAIL
        {CATALOG}.bronze.transactions
    """)
)

# COMMAND ----------

display(
    spark.sql(f"""
        DESCRIBE HISTORY
        {CATALOG}.bronze.transactions
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC