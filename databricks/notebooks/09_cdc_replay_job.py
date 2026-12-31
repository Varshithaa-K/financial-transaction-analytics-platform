# Databricks notebook source
# DBTITLE 1,Configuration and input validation
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "financial_lakehouse"

CDC_PATH = (
    "/Volumes/financial_lakehouse/"
    "landing/cdc_files/cdc_replay_001"
)

BRONZE_CDC = f"{CATALOG}.bronze.cdc_events"

SILVER_CDC = f"{CATALOG}.silver.cdc_events"

spark.conf.set("spark.sql.session.timeZone", "UTC")

landing_df = (
    spark.read
    .parquet(CDC_PATH)
    .withColumn(
        "_bronze_ingested_at",
        F.current_timestamp()
    )
)

assert landing_df.count() == 5

display(
    landing_df.groupBy(
        "table_name", "op"
    ).count()
)

# COMMAND ----------

# DBTITLE 1,Ingest CDC events into Bronze
landing_df.createOrReplaceTempView(
    "staged_bronze_cdc"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_CDC}

    USING DELTA

    AS SELECT *
    FROM staged_bronze_cdc
    WHERE 1 = 0
""")

spark.sql(f"""
    MERGE INTO {BRONZE_CDC} AS target

    USING staged_bronze_cdc AS source

    ON target.topic = source.topic

    AND target.partition = source.partition

    AND target.offset = source.offset

    WHEN NOT MATCHED THEN
        INSERT *
""")

display(
    spark.table(BRONZE_CDC)
    .groupBy("table_name", "op")
    .count()
)

assert spark.table(BRONZE_CDC).count() == 5

print("Bronze CDC ingestion: PASSED")

# COMMAND ----------

# DBTITLE 1,Validate and deduplicate Silver CDC events
bronze_cdc = spark.table(BRONZE_CDC)

invalid_events = bronze_cdc.filter(
    F.col("event_id").isNull()
    | F.col("event_time").isNull()
    | F.col("source_lsn").isNull()
    | F.col("key_json").isNull()
    | F.col("op").isNull()
    | (~F.col("op").isin("c", "u", "d"))
    | (
        F.col("op").isin("c", "u")
        & F.col("after_json").isNull()
    )
    | (
        (F.col("op") == "d")
        & F.col("before_json").isNull()
    )
)

assert invalid_events.count() == 0, (
    "Invalid CDC records found."
)

dedup_window = (
    Window.partitionBy("event_id")
    .orderBy("partition", "offset")
)

silver_stage = (
    bronze_cdc
    .withColumn(
        "_row_number",
        F.row_number().over(dedup_window)
    )
    .filter(F.col("_row_number") == 1)
    .drop("_row_number")
    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )
)

silver_stage.createOrReplaceTempView(
    "staged_silver_cdc"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_CDC}

    USING DELTA

    AS SELECT *
    FROM staged_silver_cdc
    WHERE 1 = 0
""")

spark.sql(f"""
    MERGE INTO {SILVER_CDC} AS target

    USING staged_silver_cdc AS source

    ON target.event_id = source.event_id

    WHEN NOT MATCHED THEN
        INSERT *
""")

assert spark.table(SILVER_CDC).count() == 5

print("Silver CDC validation and deduplication: PASSED")

# COMMAND ----------

# DBTITLE 1,Validate CDC event history
display(
    spark.table(SILVER_CDC)
    .select(
        "table_name",
        "op",
        "source_lsn",
        "transaction_order",
        "event_time",
        "offset",
        "before_json",
        "after_json"
    )
    .orderBy(
        "source_lsn",
        "transaction_order"
    )
)

# COMMAND ----------

display(
    spark.table(SILVER_CDC)
    .groupBy("table_name", "op")
    .count()
)

# COMMAND ----------

# DBTITLE 1,Initialize target configuration
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from decimal import Decimal
import hashlib

CATALOG = "financial_lakehouse"

CDC_EVENTS = f"{CATALOG}.silver.cdc_events"

SILVER_CARD = f"{CATALOG}.silver.cardholders"
SILVER_TX = f"{CATALOG}.silver.transactions"

CARD_DIM = f"{CATALOG}.gold.dim_cardholder"
MERCHANT_DIM = f"{CATALOG}.gold.dim_merchant"
CATEGORY_DIM = f"{CATALOG}.gold.dim_category"
DATE_DIM = f"{CATALOG}.gold.dim_date"
FACT_TABLE = f"{CATALOG}.gold.fact_transactions"

AUDIT_TABLE = f"{CATALOG}.control.cdc_applied_events"

BATCH_ID = "cdc_batch_001"

spark.conf.set("spark.sql.session.timeZone", "UTC")

events = spark.table(CDC_EVENTS)

assert events.count() == 5

def after(field):
    return F.get_json_object(
        "after_json", f"$.{field}"
    )

print("CDC configuration initialized.")

# COMMAND ----------

# DBTITLE 1,Apply cardholder SCD Type 2 change
card_changes = (
    events.filter(
        (F.col("table_name") == "cardholders")
        & (F.col("op") == "u")
    )
    .select(
        "event_id",
        F.trim(after("card_token")).alias("card_token"),
        F.trim(after("city")).alias("city"),
        F.upper(F.trim(after("state"))).alias("state"),
        F.trim(after("occupation")).alias("occupation"),
        after("updated_at").alias("updated_at_text")
    )
)

assert card_changes.count() == 1

event = card_changes.first()

event_id = event["event_id"]

effective_time = (
    F.lit(event["updated_at_text"])
    .cast("timestamp")
    .cast("timestamp_ntz")
)

already_applied = (
    spark.table(CARD_DIM)
    .filter(F.col("_snapshot_id") == event_id)
    .count()
)

assert already_applied <= 1

if already_applied == 0:

    current = (
        spark.table(CARD_DIM)
        .filter(
            (F.col("card_token") == event["card_token"])
            & F.col("is_current")
        )
    )

    assert current.count() == 1

    assert current.filter(
        F.col("effective_from") >= effective_time
    ).count() == 0

    next_sk = (
        spark.table(CARD_DIM)
        .agg(F.max("cardholder_sk"))
        .first()[0] + 1
    )

    expire_stage = (
        current
        .withColumn("effective_to", effective_time)
        .withColumn(
            "_merge_sk",
            F.col("cardholder_sk")
        )
    )

    insert_stage = (
        current
        .withColumn(
            "cardholder_sk",
            F.lit(next_sk).cast("long")
        )
        .withColumn("city", F.lit(event["city"]))
        .withColumn("state", F.lit(event["state"]))
        .withColumn(
            "occupation",
            F.lit(event["occupation"])
        )
        .withColumn(
            "attribute_hash",
            F.sha2(
                F.to_json(
                    F.struct(
                        "city", "state", "occupation"
                    ),
                    {"ignoreNullFields": "false"}
                ),
                256
            )
        )
        .withColumn("effective_from", effective_time)
        .withColumn(
            "effective_to",
            F.lit(None).cast("timestamp_ntz")
        )
        .withColumn("is_current", F.lit(True))
        .withColumn("history_source", F.lit("CDC"))
        .withColumn(
            "updated_at",
            F.lit(event["updated_at_text"]).cast("timestamp")
        )
        .withColumn("_snapshot_id", F.lit(event_id))
        .withColumn(
            "_gold_created_at",
            F.current_timestamp()
        )
        .withColumn(
            "_merge_sk",
            F.lit(None).cast("long")
        )
    )

    stage = expire_stage.unionByName(insert_stage)

    stage.createOrReplaceTempView(
        "staged_cdc_cardholder"
    )

    dim_columns = spark.table(CARD_DIM).columns

    insert_columns = ", ".join(
        f"`{c}`" for c in dim_columns
    )

    insert_values = ", ".join(
        f"source.`{c}`" for c in dim_columns
    )

    spark.sql(f"""
        MERGE INTO {CARD_DIM} AS target

        USING staged_cdc_cardholder AS source

        ON target.cardholder_sk = source._merge_sk

        WHEN MATCHED AND target.is_current = true

        THEN UPDATE SET
            target.effective_to = source.effective_to,
            target.is_current = false

        WHEN NOT MATCHED
            AND source._merge_sk IS NULL

        THEN INSERT ({insert_columns})
        VALUES ({insert_values})
    """)

    print("New SCD Type 2 version inserted.")

else:

    print("CDC dimension event already applied.")


# Synchronize current Silver cardholder record.

card_changes.createOrReplaceTempView(
    "staged_silver_cardholder_cdc"
)

spark.sql(f"""
    MERGE INTO {SILVER_CARD} AS target

    USING staged_silver_cardholder_cdc AS source

    ON target.card_token = source.card_token

    WHEN MATCHED AND (
        target.updated_at IS NULL
        OR target.updated_at <
            CAST(source.updated_at_text AS TIMESTAMP)
    )

    THEN UPDATE SET

        target.city = source.city,
        target.state = source.state,
        target.occupation = source.occupation,

        target.updated_at =
            CAST(source.updated_at_text AS TIMESTAMP),

        target._snapshot_id = source.event_id,

        target._silver_processed_at =
            current_timestamp()
""")

display(
    spark.table(CARD_DIM)
    .filter(F.col("card_token") == event["card_token"])
    .select(
        "cardholder_sk",
        "city",
        "effective_from",
        "effective_to",
        "is_current",
        "history_source"
    )
    .orderBy("effective_from")
)

# COMMAND ----------

# DBTITLE 1,Process transaction INSERT, UPDATE and DELETE events
tx_events = (
    events
    .filter(F.col("table_name") == "transactions")
    .withColumn(
        "transaction_id",
        F.get_json_object(
            "key_json", "$.transaction_id"
        )
    )
)

assert tx_events.count() == 4

assert tx_events.filter(
    F.col("transaction_id").isNull()
).count() == 0

# All transactions currently use a single Kafka partition.

assert tx_events.select("partition").distinct().count() == 1

# Resolve the final state for each transaction.

latest_window = (
    Window.partitionBy("transaction_id")
    .orderBy(F.col("offset").desc())
)

latest_events = (
    tx_events
    .withColumn(
        "_rn",
        F.row_number().over(latest_window)
    )
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

display(
    latest_events.select(
        "transaction_id",
        "op",
        "offset"
    )
)

silver_stage = latest_events.select(

    "transaction_id",

    F.trim(after("card_token")).alias("card_token"),

    F.trim(after("merchant_key")).alias("merchant_key"),

    F.lower(
        F.trim(after("transaction_category"))
    ).alias("transaction_category"),

    after("amount").cast("decimal(18,2)").alias("amount"),

    after("is_fraud").cast("boolean").alias("is_fraud"),

    F.timestamp_micros(
        after("transaction_timestamp").cast("long")
    ).cast("timestamp_ntz").alias("transaction_timestamp"),

    after("source_file").alias("source_file"),

    after("source_row_number").cast("long").alias(
        "source_row_number"
    ),

    after("ingested_at").cast("timestamp").alias(
        "ingested_at"
    ),

    F.concat(
        F.lit("kafka://"),
        F.col("topic"),
        F.lit("/"),
        F.col("partition").cast("string"),
        F.lit("/"),
        F.col("offset").cast("string")
    ).alias("_source_file_path"),

    F.col("topic").alias("_source_file_name"),

    F.col("kafka_timestamp").alias(
        "_source_file_modified_at"
    ),

    "_bronze_ingested_at",

    F.lit("postgresql_cdc").alias("_source_system"),

    F.col("event_id").alias("_snapshot_id"),

    F.current_timestamp().alias("_silver_processed_at"),

    "op"
)

silver_upserts = silver_stage.filter(
    F.col("op").isin("c", "u")
)

invalid_upserts = silver_upserts.filter(
    F.col("transaction_id").isNull()
    | F.col("card_token").isNull()
    | F.col("merchant_key").isNull()
    | F.col("transaction_category").isNull()
    | F.col("amount").isNull()
    | (F.col("amount") <= 0)
    | F.col("is_fraud").isNull()
    | F.col("transaction_timestamp").isNull()
    | F.col("ingested_at").isNull()
)

assert invalid_upserts.count() == 0

target_columns = spark.table(SILVER_TX).columns

silver_stage = silver_stage.select(
    *target_columns, "op"
)


def merge_cdc(target_table, stage_df):

    columns = spark.table(target_table).columns

    stage_df.createOrReplaceTempView(
        "staged_cdc_merge"
    )

    updates = ", ".join(
        f"target.`{c}` = source.`{c}`"
        for c in columns
        if c != "transaction_id"
    )

    insert_columns = ", ".join(
        f"`{c}`" for c in columns
    )

    insert_values = ", ".join(
        f"source.`{c}`" for c in columns
    )

    spark.sql(f"""
        MERGE INTO {target_table} AS target

        USING staged_cdc_merge AS source

        ON target.transaction_id = source.transaction_id

        WHEN MATCHED AND source.op = 'd'

        THEN DELETE

        WHEN MATCHED AND source.op IN ('c', 'u')

        THEN UPDATE SET {updates}

        WHEN NOT MATCHED AND source.op IN ('c', 'u')

        THEN INSERT ({insert_columns})
        VALUES ({insert_values})
    """)


merge_cdc(SILVER_TX, silver_stage)

print("Silver transaction CDC applied successfully.")

# COMMAND ----------

# DBTITLE 1,Apply CDC to Gold fact table
t = silver_stage.filter(
    F.col("op").isin("c", "u")
).alias("t")

c = spark.table(CARD_DIM).alias("c")
m = spark.table(MERCHANT_DIM).alias("m")
cat = spark.table(CATEGORY_DIM).alias("cat")
d = spark.table(DATE_DIM).alias("d")

gold_upserts = (
    t.join(
        c,
        (
            F.col("t.card_token") == F.col("c.card_token")
        )
        & (
            F.col("t.transaction_timestamp")
            >= F.col("c.effective_from")
        )
        & (
            F.col("c.effective_to").isNull()
            | (
                F.col("t.transaction_timestamp")
                < F.col("c.effective_to")
            )
        ),
        "left"
    )
    .join(
        m,
        F.col("t.merchant_key")
        == F.col("m.merchant_key"),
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
        F.current_timestamp().alias("_gold_loaded_at"),
        F.col("t.op")
    )
)

assert gold_upserts.count() == 1

assert gold_upserts.filter(
    F.col("cardholder_sk").isNull()
    | F.col("merchant_sk").isNull()
    | F.col("category_sk").isNull()
    | F.col("date_key").isNull()
).count() == 0, "Missing dimension key"

# Prepare DELETE records.

gold_deletes = silver_stage.filter(
    F.col("op") == "d"
).select(
    "transaction_id", "op"
)

for field in spark.table(FACT_TABLE).schema:

    if field.name not in gold_deletes.columns:

        gold_deletes = gold_deletes.withColumn(
            field.name,
            F.lit(None).cast(field.dataType)
        )

fact_columns = spark.table(FACT_TABLE).columns

gold_stage = (
    gold_upserts.select(*fact_columns, "op")
    .unionByName(
        gold_deletes.select(*fact_columns, "op")
    )
)

merge_cdc(FACT_TABLE, gold_stage)

print("Gold CDC MERGE completed successfully.")

display(
    spark.table(FACT_TABLE)
    .filter(
        F.col("source_file") == "SIMULATED_CDC_BATCH_001"
    )
    .select(
        "transaction_id",
        "cardholder_sk",
        "amount",
        "is_fraud",
        "transaction_timestamp"
    )
)

# COMMAND ----------

# DBTITLE 1,Final source-to-target reconciliation
def get_metrics(table):

    return spark.table(table).agg(
        F.count("*").alias("total_transactions"),
        F.countDistinct("transaction_id").alias(
            "unique_transactions"
        ),
        F.sum("amount").alias("total_amount"),
        F.sum(
            F.when(F.col("is_fraud"), 1)
            .otherwise(0)
        ).alias("fraud_count")
    )


for table in [SILVER_TX, FACT_TABLE]:

    result = get_metrics(table).first()

    assert result["total_transactions"] == 1852398

    assert result["unique_transactions"] == 1852398

    assert result["total_amount"] == Decimal(
        "129785760.26"
    )

    assert result["fraud_count"] == 9652

    print(f"{table}: PASSED")

    display(get_metrics(table))


# Validate SCD2 dimension.

dim = spark.table(CARD_DIM)

assert dim.count() == 1002

assert dim.filter(F.col("is_current")).count() == 999

assert (
    dim.filter(F.col("is_current"))
    .groupBy("card_token")
    .count()
    .filter(F.col("count") != 1)
    .count()
) == 0


# Verify INSERT, UPDATE and DELETE final state.

surviving_id = hashlib.md5(
    b"finflow-cdc-transaction-1"
).hexdigest()

deleted_id = hashlib.md5(
    b"finflow-cdc-transaction-2"
).hexdigest()

for table in [SILVER_TX, FACT_TABLE]:

    df = spark.table(table)

    assert df.filter(
        F.col("transaction_id") == deleted_id
    ).count() == 0

    surviving = df.filter(
        F.col("transaction_id") == surviving_id
    )

    assert surviving.count() == 1

    assert surviving.first()["amount"] == Decimal("52.50")

fact = spark.table(FACT_TABLE).filter(
    F.col("transaction_id") == surviving_id
).first()

assert fact["cardholder_sk"] == 1002

print("CDC reconciliation: PASSED")
print("SCD Type 2 validation: PASSED")
print("INSERT validation: PASSED")
print("UPDATE validation: PASSED")
print("DELETE final-state validation: PASSED")

# COMMAND ----------

# DBTITLE 1,Record applied CDC events
audit_events = (
    events.select(
        "event_id",
        "topic",
        "partition",
        "offset",
        "op",
        "source_lsn",
        "table_name"
    )
    .withColumn("batch_id", F.lit(BATCH_ID))
    .withColumn("status", F.lit("SUCCESS"))
    .withColumn("applied_at", F.current_timestamp())
)

audit_events.createOrReplaceTempView(
    "staged_applied_cdc_events"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {AUDIT_TABLE}

    USING DELTA

    AS SELECT *
    FROM staged_applied_cdc_events
    WHERE 1 = 0
""")

spark.sql(f"""
    MERGE INTO {AUDIT_TABLE} AS target

    USING staged_applied_cdc_events AS source

    ON target.event_id = source.event_id

    WHEN NOT MATCHED THEN
        INSERT *
""")

assert spark.table(AUDIT_TABLE).count() == 5

display(spark.table(AUDIT_TABLE))

print("CDC audit successfully committed.")

# COMMAND ----------

# MAGIC %md
# MAGIC