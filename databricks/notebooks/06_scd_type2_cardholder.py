# Databricks notebook source
CATALOG = "financial_lakehouse"

EVENT_PATH = (
    f"/Volumes/{CATALOG}/landing/"
    "incremental_files/scd2_demo/"
    "scd_demo_002.json"
)

event_df = (
    spark.read
    .option("multiLine", "true")
    .json(EVENT_PATH)
)

display(event_df)

# COMMAND ----------

# DBTITLE 1,Verify the current Gold dimension record
from pyspark.sql import functions as F


changed_cardholders = event_df.select(
    "card_token"
).distinct()


existing_dimension = (

    spark.table(
        f"{CATALOG}.gold.dim_cardholder"
    )

    .join(
        changed_cardholders,
        "card_token",
        "inner"
    )

    .select(
        "cardholder_sk",
        "card_token",
        "city",
        "state",
        "occupation",
        "effective_from",
        "effective_to",
        "is_current"
    )
)

display(existing_dimension)

# COMMAND ----------

# DBTITLE 1,Create the Bronze change event table
assert event_df.count() == 1

EVENT_ID = event_df.select("event_id").first()[0]

BRONZE_CHANGES = (
    f"{CATALOG}.bronze.cardholder_changes"
)

SILVER_CHANGES = (
    f"{CATALOG}.silver.cardholder_changes"
)

GOLD_DIMENSION = (
    f"{CATALOG}.gold.dim_cardholder"
)


def merge_event_log(df, target_table, view_name):

    df.createOrReplaceTempView(view_name)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target_table}
        USING DELTA
        AS
        SELECT *
        FROM {view_name}
        WHERE 1 = 0
    """)

    spark.sql(f"""
        MERGE INTO {target_table} AS t

        USING {view_name} AS s

        ON t.event_id = s.event_id

        WHEN NOT MATCHED THEN
            INSERT *
    """)


bronze_event = (

    event_df

    .withColumn(
        "_source_file_path",
        F.lit(EVENT_PATH)
    )

    .withColumn(
        "_source_file_name",
        F.lit(EVENT_PATH.split("/")[-1])
    )

    .withColumn(
        "_source_file_modified_at",
        F.col("_metadata.file_modification_time")
    )

    .withColumn(
        "_source_system",
        F.lit("postgresql")
    )

    .withColumn(
        "_bronze_ingested_at",
        F.current_timestamp()
    )
)


merge_event_log(
    bronze_event,
    BRONZE_CHANGES,
    "staging_bronze_cardholder_change"
)


print("Bronze change event saved successfully.")

# COMMAND ----------

# DBTITLE 1,Transform and validate the Silver change event
silver_event = (

    spark.table(BRONZE_CHANGES)

    .filter(
        F.col("event_id") == EVENT_ID
    )

    .withColumn(
        "card_token",
        F.trim("card_token")
    )

    .withColumn(
        "city",
        F.trim("city")
    )

    .withColumn(
        "state",
        F.upper(F.trim("state"))
    )

    .withColumn(
        "occupation",
        F.trim("occupation")
    )

    .withColumn(
        "first_seen_at",
        F.col("first_seen_at")
        .cast("timestamp_ntz")
    )

    .withColumn(
        "last_seen_at",
        F.col("last_seen_at")
        .cast("timestamp_ntz")
    )

    .withColumn(
        "updated_at",
        F.col("updated_at")
        .cast("timestamp")
    )

    .withColumn(
        "event_effective_at",
        F.col("event_effective_at")
        .cast("timestamp_ntz")
    )

    .withColumn(
        "attribute_hash",
        F.sha2(
            F.to_json(
                F.struct(
                    "city",
                    "state",
                    "occupation"
                ),
                {"ignoreNullFields": "false"}
            ),
            256
        )
    )

    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )
)


invalid_events = silver_event.filter(

    F.col("event_id").isNull()

    | F.col("card_token").isNull()

    | F.col("event_effective_at").isNull()

    | F.col("updated_at").isNull()

    | F.col("first_seen_at").isNull()

    | F.col("last_seen_at").isNull()

    | (
        F.col("first_seen_at")
        > F.col("last_seen_at")
    )

    | (
        F.col("operation") != "UPDATE"
    )
)


assert invalid_events.count() == 0

assert silver_event.count() == 1


merge_event_log(
    silver_event,
    SILVER_CHANGES,
    "staging_silver_cardholder_change"
)


silver_event = (

    spark.table(SILVER_CHANGES)

    .filter(F.col("event_id") == EVENT_ID)

)


display(
    silver_event.select(
        "event_name",
        "city",
        "state",
        "occupation",
        "event_effective_at",
        "operation"
    )
)

print("Silver change event validated successfully.")

# COMMAND ----------

# DBTITLE 1,Implement the SCD Type 2 function
def apply_scd_type2_change():

    event = silver_event.first()

    dimension = spark.table(GOLD_DIMENSION)


    # Check whether this event was already applied

    applied_events = (

        dimension

        .filter(
            (F.col("card_token") == event["card_token"])
            & (F.col("_snapshot_id") == event["event_id"])
        )

        .collect()
    )

    if applied_events:

        assert len(applied_events) == 1

        assert (
            applied_events[0]["attribute_hash"]
            == event["attribute_hash"]
        )

        print(
            "Event already applied. "
            "No new dimension version created."
        )

        return


    # Get currently active dimension version

    current_rows = (

        dimension

        .filter(
            (F.col("card_token") == event["card_token"])
            & (F.col("is_current") == True)
        )

        .collect()
    )

    assert len(current_rows) == 1, (
        "Expected one current cardholder record"
    )

    current = current_rows[0]


    # Prevent out-of-order changes from corrupting history

    assert (
        event["event_effective_at"]
        > current["effective_from"]
    ), "Change timestamp is not newer than the current version"


    assert (
        event["updated_at"] > current["updated_at"]
    ), "Source update timestamp is stale"


    # Do not generate a version unless tracked attributes changed

    if (
        event["attribute_hash"]
        == current["attribute_hash"]
    ):

        print("No tracked attribute changes detected.")

        return


    # Allocate a new surrogate key

    max_key = dimension.agg(
        F.max("cardholder_sk").alias("max_key")
    ).first()["max_key"]

    new_surrogate_key = max_key + 1


    staged_source = (

        silver_event

        .withColumn(
            "new_cardholder_sk",
            F.lit(new_surrogate_key).cast("long")
        )
    )


    # Stage one row to expire the existing version

    expire_record = (

        staged_source

        .withColumn(
            "merge_sk",
            F.lit(current["cardholder_sk"])
            .cast("long")
        )

        .withColumn(
            "merge_action",
            F.lit("EXPIRE")
        )
    )


    # Stage another row to insert the new version

    insert_record = (

        staged_source

        .withColumn(
            "merge_sk",
            F.lit(None).cast("long")
        )

        .withColumn(
            "merge_action",
            F.lit("INSERT")
        )
    )


    staged_records = expire_record.unionByName(
        insert_record
    )

    staged_records.createOrReplaceTempView(
        "staged_scd2_cardholder"
    )


    # Atomic expiration and insertion

    spark.sql(f"""

        MERGE INTO {GOLD_DIMENSION} AS t

        USING staged_scd2_cardholder AS s

        ON t.cardholder_sk = s.merge_sk
        AND t.is_current = TRUE


        WHEN MATCHED
        AND s.merge_action = 'EXPIRE'

        THEN UPDATE SET

            t.effective_to = s.event_effective_at,

            t.is_current = FALSE


        WHEN NOT MATCHED
        AND s.merge_action = 'INSERT'

        THEN INSERT (

            cardholder_sk,
            card_token,
            city,
            state,
            occupation,
            first_seen_at,
            last_seen_at,
            attribute_hash,
            effective_from,
            effective_to,
            is_current,
            history_source,
            updated_at,
            _snapshot_id,
            _gold_created_at

        )

        VALUES (

            s.new_cardholder_sk,
            s.card_token,
            s.city,
            s.state,
            s.occupation,
            s.first_seen_at,
            s.last_seen_at,
            s.attribute_hash,
            s.event_effective_at,
            CAST(NULL AS TIMESTAMP_NTZ),
            TRUE,
            'OBSERVED_SIMULATED_CHANGE',
            s.updated_at,
            s.event_id,
            current_timestamp()

        )

    """)


    print("SCD Type 2 MERGE completed.")

    print(
        "Expired surrogate key:",
        current["cardholder_sk"]
    )

    print(
        "New surrogate key:",
        new_surrogate_key
    )

# COMMAND ----------

# DBTITLE 1,Execute the SCD Type 2 MERGE
apply_scd_type2_change()

# COMMAND ----------

# DBTITLE 1,Update the Silver current cardholder record
silver_event.createOrReplaceTempView(
    "current_cardholder_change"
)


spark.sql(f"""

    MERGE INTO {CATALOG}.silver.cardholders AS t

    USING current_cardholder_change AS s

    ON t.card_token = s.card_token

    WHEN MATCHED

    AND s.updated_at > t.updated_at

    THEN UPDATE SET

        t.city = s.city,

        t.state = s.state,

        t.occupation = s.occupation,

        t.first_seen_at = s.first_seen_at,

        t.last_seen_at = s.last_seen_at,

        t.updated_at = s.updated_at,

        t._snapshot_id = s.event_id,

        t._source_file_path = s._source_file_path,

        t._source_file_name = s._source_file_name,

        t._source_file_modified_at =
            s._source_file_modified_at,

        t._bronze_ingested_at =
            s._bronze_ingested_at,

        t._silver_processed_at =
            current_timestamp()

""")


print("Silver current cardholder record updated.")

# COMMAND ----------

# DBTITLE 1,Verify the cardholder history
changed_cardholders = silver_event.select(
    "card_token"
).distinct()


history = (

    spark.table(GOLD_DIMENSION)

    .join(
        changed_cardholders,
        "card_token",
        "inner"
    )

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


display(history)

# COMMAND ----------

# DBTITLE 1,Validate dimension history integrity
from pyspark.sql.window import Window


dimension = spark.table(GOLD_DIMENSION)


dimension_metrics = dimension.agg(

    F.count("*").alias("total_versions"),

    F.countDistinct("cardholder_sk")
    .alias("unique_surrogate_keys"),

    F.countDistinct("card_token")
    .alias("unique_cardholders"),

    F.sum(
        F.when(F.col("is_current"), 1)
        .otherwise(0)
    ).alias("current_records")

)


display(dimension_metrics)


invalid_current_records = (

    dimension

    .groupBy("card_token")

    .agg(
        F.sum(
            F.when(F.col("is_current"), 1)
            .otherwise(0)
        ).alias("current_count")
    )

    .filter(
        F.col("current_count") != 1
    )
)


assert invalid_current_records.count() == 0


history_window = (

    Window.partitionBy("card_token")

    .orderBy("effective_from")
)


invalid_intervals = (

    dimension

    .withColumn(
        "next_effective_from",
        F.lead("effective_from")
        .over(history_window)
    )

    .filter(

        (
            F.col("effective_to").isNotNull()

            & (
                F.col("effective_to")
                <= F.col("effective_from")
            )
        )

        | (

            F.col("next_effective_from").isNotNull()

            & (
                F.col("effective_to").isNull()
                | (
                    F.col("effective_to")
                    != F.col("next_effective_from")
                )
            )
        )

        | (
            F.col("is_current")
            != F.col("effective_to").isNull()
        )
    )
)


assert invalid_intervals.count() == 0

print("Historical interval validation passed.")
print("Exactly one current record per cardholder verified.")

# COMMAND ----------

# DBTITLE 1,Test SCD Type 2 idempotency
before_count = spark.table(
    GOLD_DIMENSION
).count()


apply_scd_type2_change()


after_count = spark.table(
    GOLD_DIMENSION
).count()


assert before_count == after_count


print("Before count:", before_count)

print("After count:", after_count)

print("SCD Type 2 idempotency test passed.")

# COMMAND ----------

# DBTITLE 1,Verify point-in-time dimension resolution
version_window = (

    Window.partitionBy("card_token")

    .orderBy("effective_from")
)


versions = (

    spark.table(GOLD_DIMENSION)

    .join(
        silver_event.select("card_token").distinct(),
        "card_token",
        "inner"
    )

    .withColumn(
        "_previous_sk",
        F.lag("cardholder_sk")
        .over(version_window)
    )
)


# Test at the exact start of every dimension version

at_start = versions.select(

    "card_token",

    F.lit("AT_VERSION_START").alias("test_type"),

    F.col("effective_from").alias("test_timestamp"),

    F.col("cardholder_sk").alias("expected_sk")
)


# Test immediately before every new version starts

before_start = (

    versions

    .filter(F.col("_previous_sk").isNotNull())

    .select(

        "card_token",

        F.lit("BEFORE_VERSION_START")
        .alias("test_type"),

        F.expr(
            "effective_from - INTERVAL 1 MICROSECOND"
        ).alias("test_timestamp"),

        F.col("_previous_sk").alias("expected_sk")
    )
)


test_cases = at_start.unionByName(
    before_start
)


p = test_cases.alias("p")

d = spark.table(GOLD_DIMENSION).alias("d")


resolved = (

    p.join(

        d,

        (
            F.col("p.card_token")
            == F.col("d.card_token")
        )

        & (
            F.col("p.test_timestamp")
            >= F.col("d.effective_from")
        )

        & (
            F.col("d.effective_to").isNull()

            | (
                F.col("p.test_timestamp")
                < F.col("d.effective_to")
            )
        ),

        "left"
    )

    .select(
        "p.test_type",
        "p.test_timestamp",
        "p.expected_sk",

        F.col("d.cardholder_sk")
        .alias("resolved_sk"),

        F.col("d.city")
    )

    .withColumn(
        "status",

        F.when(
            F.col("expected_sk")
            == F.col("resolved_sk"),

            "PASS"
        ).otherwise("FAIL")
    )
)


display(
    resolved.orderBy("test_timestamp")
)


assert resolved.count() == test_cases.count()

assert resolved.filter(
    F.col("status") != "PASS"
).count() == 0


print("Point-in-time dimension resolution passed.")

# COMMAND ----------

# DBTITLE 1,Verify existing historical fact records
changed_cardholder_versions = (

    spark.table(GOLD_DIMENSION)

    .join(
        silver_event.select("card_token").distinct(),
        "card_token",
        "inner"
    )

    .select(
        "cardholder_sk",
        "city",
        "effective_from",
        "effective_to",
        "is_current"
    )
)


historical_facts = (

    spark.table(
        f"{CATALOG}.gold.fact_transactions"
    )

    .join(
        changed_cardholder_versions,
        "cardholder_sk",
        "inner"
    )
)


display(

    historical_facts

    .groupBy(
        "cardholder_sk",
        "city",
        "is_current"
    )

    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount").alias("total_amount")
    )
)


invalid_fact_relationships = (

    historical_facts

    .filter(

        (
            F.col("transaction_timestamp")
            < F.col("effective_from")
        )

        | (

            F.col("effective_to").isNotNull()

            & (

                F.col("transaction_timestamp")
                >= F.col("effective_to")

            )
        )
    )
)


assert historical_facts.count() > 0

assert invalid_fact_relationships.count() == 0


print("Historical fact relationships preserved successfully.")

# COMMAND ----------

# DBTITLE 1,Final transaction reconciliation
from decimal import Decimal


fact_metrics = (

    spark.table(
        f"{CATALOG}.gold.fact_transactions"
    )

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


display(fact_metrics)

result = fact_metrics.first()


assert result["total_transactions"] == 1852394

assert result["unique_transactions"] == 1852394

assert result["total_amount"] == Decimal(
    "129785332.01"
)

assert result["fraud_count"] == 9651


print("Fact reconciliation passed.")