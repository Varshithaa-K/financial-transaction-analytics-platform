# Databricks notebook source
import json

from datetime import datetime, timezone
from decimal import Decimal
from functools import reduce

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

dbutils.widgets.text("batch_id", "")
BATCH_ID = dbutils.widgets.get("batch_id")
if not re.fullmatch(r"transactions_[0-9a-f]{16}", BATCH_ID):
    raise ValueError("Supply the batch_id from the incremental manifest")
spark.conf.set("spark.sql.session.timeZone", "UTC")

SOURCE_ROOT = (
    f"/Volumes/{CATALOG}/landing/"
    "incremental_files/transactions"
)

BATCH_PATH = (
    f"{SOURCE_ROOT}/{BATCH_ID}"
)

CHECKPOINT_PATH = (
    f"/Volumes/{CATALOG}/landing/"
    "checkpoints/bronze/incremental/transactions"
)

BRONZE_TABLE = f"{CATALOG}.bronze.transactions"

SILVER_TABLE = f"{CATALOG}.silver.transactions"

WATERMARK_TABLE = (
    f"{CATALOG}.control.pipeline_watermarks"
)


spark.sql(f"""
CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} USING DELTA AS
SELECT 'transactions' AS pipeline_name,
       source_ingested_at AS watermark_ingested_at,
       transaction_id AS watermark_transaction_id,
       _snapshot_id AS last_committed_batch_id,
       current_timestamp() AS updated_at
FROM {CATALOG}.gold.fact_transactions
WHERE _snapshot_id = '{SNAPSHOT_ID}'
ORDER BY source_ingested_at DESC, transaction_id DESC
LIMIT 1
""")

manifest = json.loads(

    dbutils.fs.head(
        f"{BATCH_PATH}/manifest.json",
        100000
    )

)


assert manifest["batch_id"] == BATCH_ID

assert manifest["status"] == "READY"
assert manifest["pipeline_name"] == "transactions"
if int(manifest["metrics"]["row_count"]) <= 0:
    dbutils.notebook.exit("No new transactions")


display(dbutils.fs.ls(BATCH_PATH))

# COMMAND ----------

# DBTITLE 1,Validate the committed watermark
def epoch_microseconds(value):

    timestamp = datetime.fromisoformat(value)

    epoch = datetime(
        1970, 1, 1, tzinfo=timezone.utc
    )

    delta = timestamp - epoch

    return (

        delta.days * 86400000000

        + delta.seconds * 1000000

        + delta.microseconds

    )


watermark = (

    spark.table(WATERMARK_TABLE)

    .filter(
        F.col("pipeline_name") == "transactions"
    )

    .select(

        "*",

        F.expr(
            "unix_micros(watermark_ingested_at)"
        ).alias("watermark_epoch_us")

    )

    .first()
)


lower = manifest["lower_cursor"]

upper = manifest["upper_cursor"]


matches_lower = (

    watermark["watermark_epoch_us"]

    == epoch_microseconds(lower["ingested_at"])

    and

    watermark["watermark_transaction_id"]

    == lower["transaction_id"]

)


already_committed = (

    watermark["last_committed_batch_id"]
    == BATCH_ID

    and

    watermark["watermark_epoch_us"]
    == epoch_microseconds(upper["ingested_at"])

    and

    watermark["watermark_transaction_id"]
    == upper["transaction_id"]

)


assert matches_lower or already_committed, (
    "Batch does not match committed watermark."
)


print("Batch watermark validation passed.")
if already_committed:
    audit = spark.table(f"{CATALOG}.control.reconciliation_results").filter(
        (F.col("pipeline_name") == "transactions") & (F.col("batch_id") == BATCH_ID)
        & (F.col("status") == "SUCCESS")
    ).collect()
    if len(audit) != 1 or audit[0]["source_count"] != manifest["metrics"]["row_count"] or audit[0]["total_amount"] != Decimal(manifest["metrics"]["total_amount"]) or audit[0]["fraud_count"] != manifest["metrics"]["fraud_count"]:
        raise RuntimeError("Committed batch audit does not match the manifest")
    ack = {k: manifest[k] for k in ("pipeline_name", "batch_id", "lower_cursor", "upper_cursor", "metrics")}
    ack.update(status="COMMITTED", committed_at=datetime.now(timezone.utc).isoformat())
    dbutils.fs.put(f"{BATCH_PATH}/commit_ack.json", json.dumps(ack, indent=4), overwrite=True)
    dbutils.notebook.exit("Already committed; acknowledgement regenerated.")


# COMMAND ----------

# DBTITLE 1,Implement incremental Auto Loader ingestion
transaction_schema = """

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


def ingest_incremental_bronze():

    source_df = (

        spark.readStream

        .format("cloudFiles")

        .option(
            "cloudFiles.format",
            "parquet"
        )

        .option(
            "cloudFiles.schemaLocation",
            f"{CHECKPOINT_PATH}/schema"
        )

        .option(
            "cloudFiles.schemaEvolutionMode",
            "rescue"
        )

        .option(
            "cloudFiles.includeExistingFiles",
            "true"
        )

        .option(
            "rescuedDataColumn",
            "_rescued_data"
        )

        .option(
            "pathGlobFilter",
            "transactions.parquet"
        )

        .schema(transaction_schema)

        .load(SOURCE_ROOT)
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

            F.regexp_extract(

                F.col("_source_file_path"),

                r"/(transactions_[0-9a-f]{16})/transactions\.parquet$",

                1

            )
        )
    )


    query = (

        bronze_df.writeStream

        .format("delta")

        .outputMode("append")

        .option(

            "checkpointLocation",

            f"{CHECKPOINT_PATH}/state"

        )

        .trigger(availableNow=True)

        .toTable(BRONZE_TABLE)
    )


    query.awaitTermination()

    print("Incremental Bronze ingestion completed.")


ingest_incremental_bronze()

# COMMAND ----------

# DBTITLE 1,Validate the incremental Bronze batch
bronze_batch = (

    spark.table(BRONZE_TABLE)

    .filter(F.col("_snapshot_id") == BATCH_ID)

)


batch_metrics = bronze_batch.agg(

    F.count("*").alias("row_count"),

    F.countDistinct("transaction_id")
    .alias("unique_transactions"),

    F.sum("amount").alias("total_amount"),

    F.sum(
        F.when(F.col("is_fraud"), 1)
        .otherwise(0)
    ).alias("fraud_count"),

    F.count("_rescued_data")
    .alias("rescued_records")

)


display(batch_metrics)

result = batch_metrics.first()


expected = manifest["metrics"]


assert result["row_count"] == expected["row_count"]

assert (
    result["unique_transactions"]
    == expected["row_count"]
)

assert result["total_amount"] == Decimal(
    expected["total_amount"]
)

assert result["fraud_count"] == expected["fraud_count"]

assert result["rescued_records"] == 0


last_record = (

    bronze_batch

    .select(

        "transaction_id",

        F.expr(
            "unix_micros(ingested_at)"
        ).alias("ingested_epoch_us")

    )

    .orderBy(

        F.col("ingested_epoch_us").desc(),

        F.col("transaction_id").desc()

    )

    .first()

)


assert (

    last_record["ingested_epoch_us"]

    == epoch_microseconds(
        upper["ingested_at"]
    )

)

assert (

    last_record["transaction_id"]

    == upper["transaction_id"]

)


print("Incremental Bronze reconciliation passed.")

# COMMAND ----------

# DBTITLE 1,Clean and validate incremental Silver records
silver_batch = bronze_batch


for column_name in [

    "transaction_id",

    "card_token",

    "merchant_key",

    "transaction_category"

]:

    silver_batch = silver_batch.withColumn(

        column_name,

        F.when(

            F.length(F.trim(F.col(column_name))) > 0,

            F.trim(F.col(column_name))

        ).otherwise(
            F.lit(None).cast("string")
        )
    )


silver_batch = silver_batch.withColumn(

    "transaction_category",

    F.lower("transaction_category")

)


cardholder_keys = (

    spark.table(
        f"{CATALOG}.silver.cardholders"
    )

    .select("card_token")

    .withColumn("_card_found", F.lit(True))

)


merchant_keys = (

    spark.table(
        f"{CATALOG}.silver.merchants"
    )

    .select("merchant_key")

    .withColumn("_merchant_found", F.lit(True))

)


silver_batch = (

    silver_batch

    .join(
        cardholder_keys,
        "card_token",
        "left"
    )

    .join(
        merchant_keys,
        "merchant_key",
        "left"
    )
)


rules = [

    (
        F.col("transaction_id").isNull(),
        "MISSING_TRANSACTION_ID"
    ),

    (
        F.col("amount").isNull()
        | (F.col("amount") <= 0),
        "INVALID_AMOUNT"
    ),

    (
        F.col("transaction_timestamp").isNull(),
        "MISSING_TRANSACTION_TIMESTAMP"
    ),

    (
        F.col("transaction_category").isNull(),
        "MISSING_CATEGORY"
    ),

    (
        F.col("is_fraud").isNull(),
        "MISSING_FRAUD_INDICATOR"
    ),

    (
        F.col("ingested_at").isNull(),
        "MISSING_INGESTION_TIMESTAMP"
    ),

    (
        F.col("_card_found").isNull(),
        "CARDHOLDER_NOT_FOUND"
    ),

    (
        F.col("_merchant_found").isNull(),
        "MERCHANT_NOT_FOUND"
    ),

    (
        F.col("_rescued_data").isNotNull(),
        "SCHEMA_MISMATCH"
    )
]


evaluated = silver_batch.withColumn(

    "_dq_reasons",

    F.filter(

        F.array(*[

            F.when(condition, F.lit(reason))

            for condition, reason in rules

        ]),

        lambda value: value.isNotNull()
    )
)


invalid = evaluated.filter(
    F.size("_dq_reasons") > 0
)

invalid_count = invalid.count()


if invalid_count > 0:

    quarantine = invalid.select(

        F.lit("transactions").alias("source_table"),

        F.col("transaction_id").alias("business_key"),

        F.col("_dq_reasons").alias("rejection_reasons"),

        F.to_json(
            F.struct(*[
                F.col(c)
                for c in bronze_batch.columns
            ])
        ).alias("source_payload"),

        "_snapshot_id",

        F.current_timestamp().alias("quarantined_at")
    )

    quarantine.createOrReplaceTempView(
        "incremental_quarantine"
    )

    spark.sql(f"""

        MERGE INTO
        {CATALOG}.silver.quarantined_records AS t

        USING incremental_quarantine AS s

        ON t._snapshot_id = s._snapshot_id

        AND t.source_table = s.source_table

        AND t.business_key <=> s.business_key

        AND t.source_payload <=> s.source_payload

        WHEN NOT MATCHED THEN
            INSERT *

    """)

    raise ValueError(
        f"{invalid_count} invalid records quarantined. "
        "Watermark will not advance."
    )


accepted = (

    evaluated

    .filter(F.size("_dq_reasons") == 0)

    .drop(

        "_dq_reasons",

        "_rescued_data",

        "_card_found",

        "_merchant_found"

    )

    .withColumn(

        "_silver_processed_at",

        F.current_timestamp()

    )
)


accepted = accepted.select(
    *spark.table(SILVER_TABLE).columns
)


assert accepted.count() == expected["row_count"]

print("All incremental Silver quality checks passed.")

# COMMAND ----------

# DBTITLE 1,Implement incremental Silver MERGE
comparison_columns = [

    "card_token",

    "merchant_key",

    "transaction_category",

    "amount",

    "is_fraud",

    "transaction_timestamp",

    "source_file",

    "source_row_number",

    "ingested_at"

]


comparison_condition = reduce(

    lambda left, right: left | right,

    [

        ~F.col(f"s.{column_name}").eqNullSafe(

            F.col(f"t.{column_name}")

        )

        for column_name in comparison_columns

    ]
)


conflicts = (

    accepted.alias("s")

    .join(

        spark.table(SILVER_TABLE).alias("t"),

        F.col("s.transaction_id")
        == F.col("t.transaction_id"),

        "inner"

    )

    .filter(comparison_condition)

)


assert conflicts.count() == 0, (
    "Existing transaction ID has conflicting data. "
    "Use the CDC update pipeline."
)


accepted.createOrReplaceTempView(
    "staged_incremental_transactions"
)


spark.sql(f"""

    MERGE INTO {SILVER_TABLE} AS t

    USING staged_incremental_transactions AS s

    ON t.transaction_id = s.transaction_id

    WHEN NOT MATCHED THEN

        INSERT *

""")


print("Incremental Silver MERGE completed.")

# COMMAND ----------

# DBTITLE 1,Reconcile the Silver table
silver_metrics = (

    spark.table(SILVER_TABLE)

    .agg(

        F.count("*").alias("total_transactions"),

        F.countDistinct("transaction_id")
        .alias("unique_transactions"),

        F.sum("amount").alias("total_amount"),

        F.sum(

            F.when(F.col("is_fraud"), 1)

            .otherwise(0)

        ).alias("fraud_count")

    )
)


display(silver_metrics)


result = silver_metrics.first()


assert result["total_transactions"] == result["unique_transactions"]


print("Incremental Silver reconciliation passed.")

# COMMAND ----------

# DBTITLE 1,Initialize Gold configuration
from pyspark.sql import functions as F
from decimal import Decimal
import json

GOLD = f"{CATALOG}.gold"

FACT_TABLE = f"{GOLD}.fact_transactions"
CARDHOLDER_DIM = f"{GOLD}.dim_cardholder"
MERCHANT_DIM = f"{GOLD}.dim_merchant"
CATEGORY_DIM = f"{GOLD}.dim_category"
DATE_DIM = f"{GOLD}.dim_date"

incremental_silver = (
    spark.table(SILVER_TABLE)
    .filter(F.col("_snapshot_id") == BATCH_ID)
)

assert incremental_silver.count() == manifest["metrics"]["row_count"]

display(incremental_silver)

# COMMAND ----------

# DBTITLE 1,Extend the date dimension
existing_dates = (
    spark.table(DATE_DIM)
    .agg(
        F.min("full_date").alias("min_date"),
        F.max("full_date").alias("max_date")
    )
    .first()
)

batch_dates = (
    incremental_silver
    .agg(
        F.min(
            F.to_date("transaction_timestamp")
        ).alias("min_date"),
        F.max(
            F.to_date("transaction_timestamp")
        ).alias("max_date")
    )
    .first()
)

start_date = min(
    existing_dates["min_date"],
    batch_dates["min_date"]
)

end_date = max(
    existing_dates["max_date"],
    batch_dates["max_date"]
)

date_stage = (
    spark.range(1)
    .select(
        F.explode(
            F.sequence(
                F.lit(start_date),
                F.lit(end_date),
                F.expr("INTERVAL 1 DAY")
            )
        ).alias("full_date")
    )
    .withColumn(
        "date_key",
        F.date_format("full_date", "yyyyMMdd").cast("int")
    )
    .withColumn("year", F.year("full_date"))
    .withColumn("quarter", F.quarter("full_date"))
    .withColumn("month", F.month("full_date"))
    .withColumn(
        "month_name",
        F.date_format("full_date", "MMMM")
    )
    .withColumn("day_of_month", F.dayofmonth("full_date"))
    .withColumn(
        "day_name",
        F.date_format("full_date", "EEEE")
    )
    .withColumn("day_of_week", F.dayofweek("full_date"))
    .withColumn(
        "is_weekend",
        F.dayofweek("full_date").isin(1, 7)
    )
    .select(*spark.table(DATE_DIM).columns)
)

date_stage.createOrReplaceTempView("staged_date_dimension")

spark.sql(f"""
    MERGE INTO {DATE_DIM} AS target
    USING staged_date_dimension AS source
    ON target.date_key = source.date_key

    WHEN NOT MATCHED THEN
        INSERT *
""")

date_metrics = spark.table(DATE_DIM).agg(
    F.count("*").alias("total_dates"),
    F.countDistinct("date_key").alias("unique_dates"),
    F.min("full_date").alias("min_date"),
    F.max("full_date").alias("max_date")
).first()

expected_dates = (end_date - start_date).days + 1

assert date_metrics["total_dates"] == expected_dates
assert date_metrics["unique_dates"] == expected_dates
assert date_metrics["min_date"] == start_date
assert date_metrics["max_date"] == end_date

display(spark.table(DATE_DIM).agg(
    F.count("*").alias("total_dates"),
    F.min("full_date").alias("min_date"),
    F.max("full_date").alias("max_date")
))

print("Date dimension extension successful.")

# COMMAND ----------

# DBTITLE 1,Resolve dimension surrogate keys
t = incremental_silver.alias("t")

c = spark.table(CARDHOLDER_DIM).alias("c")
m = spark.table(MERCHANT_DIM).alias("m")
cat = spark.table(CATEGORY_DIM).alias("cat")
d = spark.table(DATE_DIM).alias("d")

fact_stage = (
    t.join(
        c,
        (
            F.col("t.card_token") == F.col("c.card_token")
        ) & (
            F.col("t.transaction_timestamp")
            >= F.col("c.effective_from")
        ) & (
            F.col("c.effective_to").isNull()
            |
            (
                F.col("t.transaction_timestamp")
                < F.col("c.effective_to")
            )
        ),
        "left"
    )
    .join(
        m,
        F.col("t.merchant_key") == F.col("m.merchant_key"),
        "left"
    )
    .join(
        cat,
        F.col("t.transaction_category")
        == F.col("cat.category_name"),
        "left"
    )
    .join(
        d,
        F.to_date("t.transaction_timestamp")
        == F.col("d.full_date"),
        "left"
    )
    .select(
        F.col("t.transaction_id"),
        F.col("c.cardholder_sk"),
        F.col("m.merchant_sk"),
        F.col("cat.category_sk"),
        F.col("d.date_key"),
        F.col("t.transaction_timestamp"),
        F.col("t.amount"),
        F.col("t.is_fraud"),
        F.col("t.source_file"),
        F.col("t.source_row_number"),
        F.col("t.ingested_at").alias("source_ingested_at"),
        F.col("t._snapshot_id"),
        F.current_timestamp().alias("_gold_loaded_at")
    )
    .select(*spark.table(FACT_TABLE).columns)
)

display(fact_stage)

# COMMAND ----------

# DBTITLE 1,Validate dimension relationships
invalid_facts = fact_stage.filter(
    F.col("transaction_id").isNull()
    | F.col("cardholder_sk").isNull()
    | F.col("merchant_sk").isNull()
    | F.col("category_sk").isNull()
    | F.col("date_key").isNull()
)

duplicate_facts = (
    fact_stage
    .groupBy("transaction_id")
    .count()
    .filter(F.col("count") > 1)
)

assert invalid_facts.count() == 0, "Missing dimension keys"

assert duplicate_facts.count() == 0, "Duplicate fact records"

assert fact_stage.count() == incremental_silver.count()

print("Fact granularity validation: PASSED")
print("Dimension relationship validation: PASSED")
print("Surrogate key validation: PASSED")

# COMMAND ----------

# DBTITLE 1,Validate SCD Type 2 historical lookups
dbutils.widgets.dropdown("validate_demo_expectations", "false", ["false", "true"])
if dbutils.widgets.get("validate_demo_expectations") == "true":
    expectations = json.loads(
        dbutils.fs.head(
            f"{BATCH_PATH}/incremental_test_expectations.json",
            100000
        )
    )

    expected_df = spark.createDataFrame(
        [
            (
                item["transaction_id"],
                item["scenario"],
                int(item["expected_cardholder_sk"])
            )
            for item in expectations
        ],
        """
        transaction_id STRING,
        scenario STRING,
        expected_cardholder_sk LONG
        """
    )

    scd_validation = (
        expected_df.alias("e")
        .join(
            fact_stage.alias("f"),
            "transaction_id",
            "full"
        )
        .select(
            "transaction_id",
            F.col("e.scenario"),
            F.col("f.transaction_timestamp"),
            F.col("e.expected_cardholder_sk"),
            F.col("f.cardholder_sk").alias("actual_cardholder_sk"),
            F.col("f.amount")
        )
        .withColumn(
            "validation_status",
            F.when(
                F.col("expected_cardholder_sk").isNotNull()
                & (
                    F.col("expected_cardholder_sk")
                    == F.col("actual_cardholder_sk")
                ),
                "PASS"
            ).otherwise("FAIL")
        )
    )

    display(
        scd_validation.orderBy("transaction_timestamp")
    )

    assert scd_validation.count() == len(expectations)

    assert scd_validation.filter(
        F.col("validation_status") != "PASS"
    ).count() == 0

    print("SCD Type 2 point-in-time lookup: PASSED")


# COMMAND ----------

# DBTITLE 1,Incremental MERGE into Gold fact table
from functools import reduce

business_columns = [
    "cardholder_sk",
    "merchant_sk",
    "category_sk",
    "date_key",
    "transaction_timestamp",
    "amount",
    "is_fraud",
    "source_file",
    "source_row_number",
    "source_ingested_at"
]

conflict_condition = reduce(
    lambda a, b: a | b,
    [
        ~F.col(f"target.{column}").eqNullSafe(
            F.col(f"source.{column}")
        )
        for column in business_columns
    ]
)

conflicting_facts = (
    spark.table(FACT_TABLE).alias("target")
    .join(
        fact_stage.alias("source"),
        F.col("target.transaction_id")
        == F.col("source.transaction_id"),
        "inner"
    )
    .filter(conflict_condition)
)

assert conflicting_facts.count() == 0, (
    "Existing transaction IDs contain conflicting data."
)

fact_stage.createOrReplaceTempView("staged_fact_transactions")

spark.sql(f"""
    MERGE INTO {FACT_TABLE} AS target
    USING staged_fact_transactions AS source

    ON target.transaction_id = source.transaction_id

    WHEN NOT MATCHED THEN
        INSERT *
""")

print("Incremental Gold fact load completed.")

# COMMAND ----------

# DBTITLE 1,Gold reconciliation
def get_fact_metrics(df):
    return df.agg(
        F.count("*").alias("total_transactions"),
        F.countDistinct("transaction_id").alias(
            "unique_transactions"
        ),
        F.sum("amount").alias("total_amount"),
        F.sum(
            F.when(F.col("is_fraud") == True, 1)
            .otherwise(0)
        ).alias("fraud_count")
    )


gold_batch = spark.table(FACT_TABLE).filter(
    F.col("_snapshot_id") == BATCH_ID
)

batch_metrics = get_fact_metrics(gold_batch).first()

assert batch_metrics["total_transactions"] == manifest["metrics"]["row_count"]
assert batch_metrics["unique_transactions"] == manifest["metrics"]["row_count"]
assert batch_metrics["total_amount"] == Decimal(manifest["metrics"]["total_amount"])
assert batch_metrics["fraud_count"] == manifest["metrics"]["fraud_count"]

gold_metrics = get_fact_metrics(
    spark.table(FACT_TABLE)
)

result = gold_metrics.first()

assert result["total_transactions"] == result["unique_transactions"]

assert get_fact_metrics(spark.table(SILVER_TABLE)).first() == result, "Silver/Gold reconciliation mismatch"
display(gold_metrics)

print("Incremental batch reconciliation: PASSED")
print("Complete Gold reconciliation: PASSED")

# COMMAND ----------

# DBTITLE 1,Capture metrics before reprocessing
from decimal import Decimal
from pyspark.sql import functions as F
import json

TABLES = {
    "bronze": BRONZE_TABLE,
    "silver": SILVER_TABLE,
    "gold": FACT_TABLE
}

manifest = json.loads(
    dbutils.fs.head(
        f"{BATCH_PATH}/manifest.json",
        100000
    )
)

def capture_pipeline_metrics():

    results = {}

    for layer, table in TABLES.items():

        df = spark.table(table)

        batch_df = df.filter(
            F.col("_snapshot_id") == BATCH_ID
        )

        results[layer] = {
            "overall": get_fact_metrics(df).first().asDict(),
            "batch": get_fact_metrics(batch_df).first().asDict()
        }

    return results


before_replay = capture_pipeline_metrics()

for layer, metrics in before_replay.items():
    print(f"\n{layer.upper()}")
    print(metrics)

# COMMAND ----------

# DBTITLE 1,Reprocess the same batch
ingest_incremental_bronze()

# COMMAND ----------

# DBTITLE 1,Validate idempotency
after_replay = capture_pipeline_metrics()

assert before_replay == after_replay, (
    "Pipeline metrics changed after reprocessing."
)

for layer, metrics in after_replay.items():

    overall = metrics["overall"]
    batch = metrics["batch"]

    if layer != "bronze":
        assert overall["total_transactions"] == overall["unique_transactions"]

    assert batch["total_transactions"] == manifest["metrics"]["row_count"]
    assert batch["unique_transactions"] == manifest["metrics"]["row_count"]
    assert batch["total_amount"] == Decimal(manifest["metrics"]["total_amount"])
    assert batch["fraud_count"] == manifest["metrics"]["fraud_count"]

    print(f"{layer.upper()} IDEMPOTENCY TEST: PASSED")

print("\nPipeline idempotency validation successful.")

# COMMAND ----------

# DBTITLE 1,Create reconciliation audit table
RECON_TABLE = (
    f"{CATALOG}.control.reconciliation_results"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {RECON_TABLE} (
        pipeline_name STRING,
        batch_id STRING,
        source_count BIGINT,
        bronze_count BIGINT,
        silver_count BIGINT,
        gold_count BIGINT,
        total_amount DECIMAL(18, 2),
        fraud_count BIGINT,
        status STRING,
        validated_at TIMESTAMP
    )
    USING DELTA
""")

# COMMAND ----------

source_metrics = manifest["metrics"]

source_count = int(source_metrics["row_count"])

bronze_count = after_replay["bronze"]["batch"][
    "total_transactions"
]

silver_count = after_replay["silver"]["batch"][
    "total_transactions"
]

gold_count = after_replay["gold"]["batch"][
    "total_transactions"
]

source_amount = Decimal(source_metrics["total_amount"])
source_fraud_count = int(source_metrics["fraud_count"])

assert source_count == bronze_count == silver_count == gold_count

for layer in TABLES:

    batch = after_replay[layer]["batch"]

    assert batch["unique_transactions"] == source_count
    assert batch["total_amount"] == source_amount
    assert batch["fraud_count"] == source_fraud_count


recon_df = spark.createDataFrame(
    [
        (
            "transactions",
            BATCH_ID,
            source_count,
            bronze_count,
            silver_count,
            gold_count,
            source_amount,
            source_fraud_count,
            "SUCCESS"
        )
    ],
    """
    pipeline_name STRING,
    batch_id STRING,
    source_count LONG,
    bronze_count LONG,
    silver_count LONG,
    gold_count LONG,
    total_amount DECIMAL(18,2),
    fraud_count LONG,
    status STRING
    """
).withColumn(
    "validated_at",
    F.current_timestamp()
)

recon_df.createOrReplaceTempView(
    "staged_reconciliation_results"
)

spark.sql(f"""
    MERGE INTO {RECON_TABLE} AS target

    USING staged_reconciliation_results AS source

    ON target.pipeline_name = source.pipeline_name
    AND target.batch_id = source.batch_id

    WHEN NOT MATCHED THEN
        INSERT *
""")

audit_df = spark.table(RECON_TABLE).filter(
    (F.col("pipeline_name") == "transactions")
    & (F.col("batch_id") == BATCH_ID)
)

assert audit_df.count() == 1

audit = audit_df.first()

assert audit["status"] == "SUCCESS"
assert audit["source_count"] == source_count
assert audit["bronze_count"] == bronze_count
assert audit["silver_count"] == silver_count
assert audit["gold_count"] == gold_count
assert audit["total_amount"] == source_amount
assert audit["fraud_count"] == source_fraud_count

display(audit_df)

print("Reconciliation audit recorded successfully.")

# COMMAND ----------

# DBTITLE 1,Commit Databricks watermark
from datetime import datetime, timezone

WATERMARK_TABLE = (
    f"{CATALOG}.control.pipeline_watermarks"
)

lower = manifest["lower_cursor"]
upper = manifest["upper_cursor"]

assert manifest["status"] == "READY"
assert manifest["batch_id"] == BATCH_ID
assert manifest["pipeline_name"] == "transactions"


def epoch_microseconds(value):

    dt = datetime.fromisoformat(value)

    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)

    delta = dt.astimezone(timezone.utc) - epoch

    return (
        delta.days * 86400000000
        + delta.seconds * 1000000
        + delta.microseconds
    )


def read_cloud_watermark():

    df = (
        spark.table(WATERMARK_TABLE)
        .filter(F.col("pipeline_name") == "transactions")
        .withColumn(
            "watermark_us",
            F.expr("unix_micros(watermark_ingested_at)")
        )
    )

    assert df.count() == 1

    return df.first()


current = read_cloud_watermark()

current_cursor = (
    current["watermark_us"],
    current["watermark_transaction_id"]
)

lower_cursor = (
    epoch_microseconds(lower["ingested_at"]),
    lower["transaction_id"]
)

upper_cursor = (
    epoch_microseconds(upper["ingested_at"]),
    upper["transaction_id"]
)

assert upper_cursor > lower_cursor

assert (
    current_cursor == lower_cursor
    or (
        current_cursor == upper_cursor
        and current["last_committed_batch_id"] == BATCH_ID
    )
), "Unexpected watermark state. Commit aborted."


commit_df = spark.createDataFrame(
    [
        (
            "transactions",
            lower["ingested_at"],
            lower["transaction_id"],
            upper["ingested_at"],
            upper["transaction_id"],
            BATCH_ID
        )
    ],
    """
    pipeline_name STRING,
    lower_ts STRING,
    lower_id STRING,
    upper_ts STRING,
    upper_id STRING,
    batch_id STRING
    """
).withColumn(
    "lower_ts",
    F.col("lower_ts").cast("timestamp")
).withColumn(
    "upper_ts",
    F.col("upper_ts").cast("timestamp")
)

commit_df.createOrReplaceTempView(
    "staged_watermark_commit"
)

spark.sql(f"""
    MERGE INTO {WATERMARK_TABLE} AS target

    USING staged_watermark_commit AS source

    ON target.pipeline_name = source.pipeline_name

    WHEN MATCHED
        AND target.watermark_ingested_at = source.lower_ts
        AND target.watermark_transaction_id = source.lower_id

    THEN UPDATE SET
        target.watermark_ingested_at = source.upper_ts,
        target.watermark_transaction_id = source.upper_id,
        target.last_committed_batch_id = source.batch_id,
        target.updated_at = current_timestamp()
""")

committed = read_cloud_watermark()

assert committed["watermark_us"] == upper_cursor[0]

assert committed["watermark_transaction_id"] == upper_cursor[1]

assert committed["last_committed_batch_id"] == BATCH_ID

display(
    spark.table(WATERMARK_TABLE)
    .filter(F.col("pipeline_name") == "transactions")
)

print("Databricks watermark committed successfully.")

# COMMAND ----------

# DBTITLE 1,Generate commit acknowledgement
ack = {
    "pipeline_name": "transactions",
    "batch_id": BATCH_ID,
    "status": "COMMITTED",
    "lower_cursor": lower,
    "upper_cursor": upper,
    "metrics": manifest["metrics"],
    "committed_at": datetime.now(
        timezone.utc
    ).isoformat()
}

ack_path = f"{BATCH_PATH}/commit_ack.json"

dbutils.fs.put(
    ack_path,
    json.dumps(ack, indent=4),
    overwrite=True
)

print(json.dumps(ack, indent=4))

print(f"\nAcknowledgement saved to: {ack_path}")