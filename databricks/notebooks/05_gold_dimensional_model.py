# Databricks notebook source
# DBTITLE 1,Configure the notebook
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from decimal import Decimal

import re
dbutils.widgets.text("catalog", "financial_lakehouse")
CATALOG = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CATALOG):
    raise ValueError("Invalid catalog name")

SILVER = f"{CATALOG}.silver"

GOLD = f"{CATALOG}.gold"

dbutils.widgets.text("snapshot_id", "")
SNAPSHOT_ID = dbutils.widgets.get("snapshot_id")
if not re.fullmatch(r"[0-9]{8}T[0-9]{6}Z_[0-9a-f]{8}", SNAPSHOT_ID):
    raise ValueError("Supply the snapshot_id from the extraction manifest")


cardholders = (
    spark.table(f"{SILVER}.cardholders")
    .filter(F.col("_snapshot_id") == SNAPSHOT_ID)
)

merchants = (
    spark.table(f"{SILVER}.merchants")
    .filter(F.col("_snapshot_id") == SNAPSHOT_ID)
)

transactions = (
    spark.table(f"{SILVER}.transactions")
    .filter(F.col("_snapshot_id") == SNAPSHOT_ID)
)

# COMMAND ----------

# DBTITLE 1,Create reusable dimension functions
def assign_surrogate_key(
    df,
    business_key,
    surrogate_key
):

    key_window = Window.orderBy(
        F.col(business_key)
    )

    return df.withColumn(
        surrogate_key,
        F.row_number()
        .over(key_window)
        .cast("long")
    )


def save_initial_gold_table(df, table_name):

    target = f"{GOLD}.{table_name}"

    if spark.catalog.tableExists(target):

        print(
            f"Table already exists. "
            f"Preserving existing data: {target}"
        )

        return

    temp_view = f"staging_{table_name}"

    df.createOrReplaceTempView(temp_view)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target}
        USING DELTA
        AS
        SELECT *
        FROM {temp_view}
    """)

    print(f"Created Gold table: {target}")


def cardholder_attribute_hash():

    return F.sha2(

        F.to_json(
            F.struct(
                F.col("city"),
                F.col("state"),
                F.col("occupation")
            ),
            {"ignoreNullFields": "false"}
        ),

        256
    )

# COMMAND ----------

# DBTITLE 1,Build the cardholder dimension
dim_cardholder = assign_surrogate_key(
    cardholders,
    "card_token",
    "cardholder_sk"
)


dim_cardholder = (

    dim_cardholder

    .withColumn(
        "attribute_hash",
        cardholder_attribute_hash()
    )

    .withColumn(
        "effective_from",
        F.col("first_seen_at")
    )

    .withColumn(
        "effective_to",
        F.lit(None).cast("timestamp_ntz")
    )

    .withColumn(
        "is_current",
        F.lit(True)
    )

    .withColumn(
        "history_source",
        F.lit("BASELINE_ASSUMED")
    )

    .withColumn(
        "_gold_created_at",
        F.current_timestamp()
    )

    .select(
        "cardholder_sk",
        "card_token",
        "city",
        "state",
        "occupation",
        "first_seen_at",
        "last_seen_at",
        "attribute_hash",
        "effective_from",
        "effective_to",
        "is_current",
        "history_source",
        "updated_at",
        "_snapshot_id",
        "_gold_created_at"
    )
)


save_initial_gold_table(
    dim_cardholder,
    "dim_cardholder"
)

# COMMAND ----------

# DBTITLE 1,Build the merchant dimension
dim_merchant = assign_surrogate_key(
    merchants,
    "merchant_key",
    "merchant_sk"
)


dim_merchant = (

    dim_merchant

    .withColumn(
        "_gold_created_at",
        F.current_timestamp()
    )

    .select(
        "merchant_sk",
        "merchant_key",
        "merchant_name",
        "first_seen_at",
        "last_seen_at",
        "updated_at",
        "_snapshot_id",
        "_gold_created_at"
    )
)


save_initial_gold_table(
    dim_merchant,
    "dim_merchant"
)

# COMMAND ----------

# DBTITLE 1,Build the category dimension
categories = (

    transactions

    .select(
        F.col("transaction_category")
        .alias("category_name")
    )

    .distinct()
)


dim_category = assign_surrogate_key(
    categories,
    "category_name",
    "category_sk"
)


dim_category = (

    dim_category

    .withColumn(
        "_snapshot_id",
        F.lit(SNAPSHOT_ID)
    )

    .withColumn(
        "_gold_created_at",
        F.current_timestamp()
    )

    .select(
        "category_sk",
        "category_name",
        "_snapshot_id",
        "_gold_created_at"
    )
)


save_initial_gold_table(
    dim_category,
    "dim_category"
)

# COMMAND ----------

# DBTITLE 1,Build the date dimension
date_range = transactions.agg(

    F.min(
        F.to_date("transaction_timestamp")
    ).alias("start_date"),

    F.max(
        F.to_date("transaction_timestamp")
    ).alias("end_date")

).first()


start_date = date_range["start_date"]

end_date = date_range["end_date"]


print("Start date:", start_date)
print("End date:", end_date)


dates = spark.range(1).select(

    F.explode(
        F.sequence(
            F.lit(start_date),
            F.lit(end_date),
            F.expr("INTERVAL 1 DAY")
        )
    ).alias("full_date")
)


dim_date = (

    dates

    .withColumn(
        "date_key",
        F.date_format(
            "full_date",
            "yyyyMMdd"
        ).cast("int")
    )

    .withColumn("year", F.year("full_date"))

    .withColumn("quarter", F.quarter("full_date"))

    .withColumn("month", F.month("full_date"))

    .withColumn(
        "month_name",
        F.date_format("full_date", "MMMM")
    )

    .withColumn(
        "day_of_month",
        F.dayofmonth("full_date")
    )

    .withColumn(
        "day_name",
        F.date_format("full_date", "EEEE")
    )

    .withColumn(
        "day_of_week",
        F.dayofweek("full_date")
    )

    .withColumn(
        "is_weekend",
        F.col("day_of_week").isin(1, 7)
    )

    .select(
        "date_key",
        "full_date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day_of_month",
        "day_name",
        "day_of_week",
        "is_weekend"
    )
)


save_initial_gold_table(
    dim_date,
    "dim_date"
)

# COMMAND ----------

# DBTITLE 1,Load the created dimensions
dc = spark.table(
    f"{GOLD}.dim_cardholder"
).alias("c")


dm = spark.table(
    f"{GOLD}.dim_merchant"
).alias("m")


dcat = spark.table(
    f"{GOLD}.dim_category"
).alias("cat")


dd = spark.table(
    f"{GOLD}.dim_date"
).alias("d")


t = transactions.alias("t")

# COMMAND ----------

# DBTITLE 1,Build the transaction fact table
fact_transactions = (

    t

    # Cardholder point-in-time dimension lookup

    .join(
        dc,

        (
            F.col("t.card_token")
            == F.col("c.card_token")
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


    # Merchant dimension lookup

    .join(
        dm,

        F.col("t.merchant_key")
        == F.col("m.merchant_key"),

        "left"
    )


    # Category dimension lookup

    .join(
        dcat,

        F.col("t.transaction_category")
        == F.col("cat.category_name"),

        "left"
    )


    # Date dimension lookup

    .join(
        dd,

        F.to_date(
            F.col("t.transaction_timestamp")
        ) == F.col("d.full_date"),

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

        F.col("t.ingested_at")
        .alias("source_ingested_at"),

        F.col("t._snapshot_id"),

        F.current_timestamp()
        .alias("_gold_loaded_at")
    )
)

# COMMAND ----------

# DBTITLE 1,Validate the fact before writing
fact_metrics = fact_transactions.agg(

    F.count("*").alias("total_rows"),

    F.countDistinct("transaction_id")
    .alias("unique_transactions"),

    F.sum("amount").alias("total_amount"),

    F.sum(
        F.when(F.col("is_fraud"), 1)
        .otherwise(0)
    ).alias("fraud_count"),

    F.sum(
        F.when(

            F.col("cardholder_sk").isNull()
            | F.col("merchant_sk").isNull()
            | F.col("category_sk").isNull()
            | F.col("date_key").isNull(),

            1

        ).otherwise(0)
    ).alias("missing_dimension_keys")

)


display(fact_metrics)

result = fact_metrics.first()


import json
source_manifest = json.loads(dbutils.fs.head(
    f"/Volumes/{CATALOG}/landing/historical_files/{SNAPSHOT_ID}/manifest.json", 100000
))
source_metrics = source_manifest["source_metrics"]
expected_tx = source_metrics["transactions"]
assert result["total_rows"] == expected_tx["row_count"]

assert result["unique_transactions"] == expected_tx["unique_transaction_ids"]

assert result["total_amount"] == Decimal(
    expected_tx["total_amount"]
)

assert result["fraud_count"] == expected_tx["fraud_count"]

assert result["missing_dimension_keys"] == 0


print("Fact table validation passed.")

# COMMAND ----------

# DBTITLE 1,Save the fact table
save_initial_gold_table(
    fact_transactions,
    "fact_transactions"
)

# COMMAND ----------

# DBTITLE 1,Validate dimension keys and fact grain
gold_tables = {

    "dim_cardholder": ("cardholder_sk", source_metrics["cardholders"]["row_count"]),

    "dim_merchant": ("merchant_sk", source_metrics["merchants"]["row_count"]),

    "dim_category": ("category_sk", categories.count()),

    "dim_date": ("date_key", (end_date - start_date).days + 1),

    "fact_transactions": ("transaction_id", expected_tx["row_count"])
}


validation_results = []

for table_name, config in gold_tables.items():

    key_column, expected_count = config

    df = spark.table(
        f"{GOLD}.{table_name}"
    )

    metrics = df.agg(

        F.count("*").alias("total_rows"),

        F.countDistinct(key_column)
        .alias("unique_keys")

    ).first()

    actual_count = metrics["total_rows"]

    invalid_keys = (
        actual_count - metrics["unique_keys"]
    )

    status = (
        "PASS"
        if actual_count == expected_count
        and invalid_keys == 0
        else "FAIL"
    )

    validation_results.append((
        table_name,
        expected_count,
        actual_count,
        invalid_keys,
        status
    ))


validation_df = spark.createDataFrame(

    validation_results,

    [
        "table_name",
        "expected_count",
        "actual_count",
        "duplicate_or_null_keys",
        "status"
    ]
)


display(validation_df)

assert all(
    row[-1] == "PASS"
    for row in validation_results
)

print("All Gold key validations passed.")

# COMMAND ----------

# DBTITLE 1,Validate referential integrity
fact = spark.table(
    f"{GOLD}.fact_transactions"
)


relationships = {

    "cardholder_sk": "dim_cardholder",

    "merchant_sk": "dim_merchant",

    "category_sk": "dim_category",

    "date_key": "dim_date"
}


results = []

for foreign_key, dimension_table in relationships.items():

    dimension_keys = (
        spark.table(
            f"{GOLD}.{dimension_table}"
        )
        .select(foreign_key)
    )

    orphan_count = (

        fact

        .join(
            dimension_keys,
            foreign_key,
            "left_anti"
        )

        .count()
    )

    results.append((
        dimension_table,
        foreign_key,
        orphan_count,
        "PASS" if orphan_count == 0 else "FAIL"
    ))


relationship_df = spark.createDataFrame(

    results,

    [
        "dimension_table",
        "foreign_key",
        "orphan_fact_records",
        "status"
    ]
)


display(relationship_df)


assert all(
    row[2] == 0
    for row in results
)

print("Referential integrity validation passed.")

# COMMAND ----------

# DBTITLE 1,Execute a business analytics query
# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     d.year,
# MAGIC     d.month,
# MAGIC     c.category_name,
# MAGIC
# MAGIC     COUNT(*) AS total_transactions,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(f.amount),
# MAGIC         2
# MAGIC     ) AS total_transaction_amount,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN f.is_fraud THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS fraud_transactions
# MAGIC
# MAGIC FROM financial_lakehouse.gold.fact_transactions f
# MAGIC
# MAGIC JOIN financial_lakehouse.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC
# MAGIC JOIN financial_lakehouse.gold.dim_category c
# MAGIC     ON f.category_sk = c.category_sk
# MAGIC
# MAGIC GROUP BY
# MAGIC     d.year,
# MAGIC     d.month,
# MAGIC     c.category_name
# MAGIC
# MAGIC ORDER BY
# MAGIC     d.year,
# MAGIC     d.month,
# MAGIC     total_transactions DESC;