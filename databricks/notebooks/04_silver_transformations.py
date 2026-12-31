# Databricks notebook source
# DBTITLE 1,Configure the notebook
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from decimal import Decimal
from functools import reduce

import re
dbutils.widgets.text("catalog", "financial_lakehouse")
CATALOG = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CATALOG):
    raise ValueError("Invalid catalog name")

dbutils.widgets.text("snapshot_id", "")
SNAPSHOT_ID = dbutils.widgets.get("snapshot_id")
if not re.fullmatch(r"[0-9]{8}T[0-9]{6}Z_[0-9a-f]{8}", SNAPSHOT_ID):
    raise ValueError("Supply the snapshot_id from the extraction manifest")

BRONZE = f"{CATALOG}.bronze"

SILVER = f"{CATALOG}.silver"

CONTROL = f"{CATALOG}.control"

# COMMAND ----------

# DBTITLE 1,Create reusable transformation functions
def read_bronze(table_name):

    df = (
        spark.table(f"{BRONZE}.{table_name}")
        .filter(F.col("_snapshot_id") == SNAPSHOT_ID)
    )

    return df.withColumn(
        "_raw_payload",
        F.to_json(
            F.struct(*[F.col(c) for c in df.columns])
        )
    )


def standardize_strings(df, columns):

    for column_name in columns:

        df = df.withColumn(
            column_name,
            F.when(
                F.length(F.trim(F.col(column_name))) > 0,
                F.trim(F.col(column_name))
            ).otherwise(F.lit(None).cast("string"))
        )

    return df


def to_quarantine(df, table_name, key_column):

    return df.select(

        F.lit(table_name).alias("source_table"),

        F.col(key_column)
        .cast("string")
        .alias("business_key"),

        F.col("_dq_reasons")
        .alias("rejection_reasons"),

        F.col("_raw_payload")
        .alias("source_payload"),

        F.col("_snapshot_id"),

        F.current_timestamp()
        .alias("quarantined_at")
    )


def classify_records(
    df,
    table_name,
    key_column,
    ordering_column,
    rules
):

    evaluated = df.withColumn(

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

    valid = evaluated.filter(
        F.size("_dq_reasons") == 0
    )

    dedup_window = (
        Window.partitionBy(key_column)
        .orderBy(
            F.col(ordering_column).desc_nulls_last(),
            F.col("_bronze_ingested_at").desc(),
            F.sha2(F.col("_raw_payload"), 256).desc()
        )
    )

    ranked = valid.withColumn(
        "_row_rank",
        F.row_number().over(dedup_window)
    )

    duplicates = (
        ranked
        .filter(F.col("_row_rank") > 1)
        .withColumn(
            "_dq_reasons",
            F.array(F.lit("DUPLICATE_BUSINESS_KEY"))
        )
    )

    accepted = (
        ranked
        .filter(F.col("_row_rank") == 1)
        .drop(
            "_row_rank",
            "_dq_reasons",
            "_raw_payload",
            "_rescued_data",
            "_card_found",
            "_merchant_found"
        )
        .withColumn(
            "_silver_processed_at",
            F.current_timestamp()
        )
    )

    rejected = (
        to_quarantine(invalid, table_name, key_column)
        .unionByName(
            to_quarantine(
                duplicates,
                table_name,
                key_column
            )
        )
    )

    return accepted, rejected

# COMMAND ----------

# DBTITLE 1,Build Silver cardholders
cardholders = read_bronze("cardholders")

cardholders = standardize_strings(
    cardholders,
    ["card_token", "city", "state", "occupation"]
)

cardholders = cardholders.withColumn(
    "state",
    F.upper(F.col("state"))
)


cardholder_rules = [

    (
        F.col("card_token").isNull(),
        "MISSING_CARD_TOKEN"
    ),

    (
        F.col("updated_at").isNull(),
        "MISSING_UPDATED_TIMESTAMP"
    ),

    (
        F.col("first_seen_at").isNull()
        | F.col("last_seen_at").isNull(),
        "MISSING_ACTIVITY_TIMESTAMP"
    ),

    (
        F.col("first_seen_at") > F.col("last_seen_at"),
        "INVALID_ACTIVITY_DATE_RANGE"
    ),

    (
        F.col("_rescued_data").isNotNull(),
        "SCHEMA_MISMATCH"
    )
]


silver_cardholders, rejected_cardholders = classify_records(
    cardholders,
    "cardholders",
    "card_token",
    "updated_at",
    cardholder_rules
)

# COMMAND ----------

# DBTITLE 1,Build Silver merchants
merchants = read_bronze("merchants")

merchants = standardize_strings(
    merchants,
    ["merchant_key", "merchant_name"]
)


merchant_rules = [

    (
        F.col("merchant_key").isNull(),
        "MISSING_MERCHANT_KEY"
    ),

    (
        F.col("merchant_name").isNull(),
        "MISSING_MERCHANT_NAME"
    ),

    (
        F.col("updated_at").isNull(),
        "MISSING_UPDATED_TIMESTAMP"
    ),

    (
        F.col("first_seen_at").isNull()
        | F.col("last_seen_at").isNull(),
        "MISSING_ACTIVITY_TIMESTAMP"
    ),

    (
        F.col("first_seen_at") > F.col("last_seen_at"),
        "INVALID_ACTIVITY_DATE_RANGE"
    ),

    (
        F.col("_rescued_data").isNotNull(),
        "SCHEMA_MISMATCH"
    )
]


silver_merchants, rejected_merchants = classify_records(
    merchants,
    "merchants",
    "merchant_key",
    "updated_at",
    merchant_rules
)

# COMMAND ----------

# DBTITLE 1,Build Silver transactions
transactions = read_bronze("transactions")

transactions = standardize_strings(
    transactions,
    [
        "transaction_id",
        "card_token",
        "merchant_key",
        "transaction_category"
    ]
)

transactions = transactions.withColumn(
    "transaction_category",
    F.lower(F.col("transaction_category"))
)


# Validate cardholder relationships

cardholder_keys = (
    silver_cardholders
    .select("card_token")
    .withColumn("_card_found", F.lit(True))
)


# Validate merchant relationships

merchant_keys = (
    silver_merchants
    .select("merchant_key")
    .withColumn("_merchant_found", F.lit(True))
)


transactions = (
    transactions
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


transaction_rules = [

    (
        F.col("transaction_id").isNull(),
        "MISSING_TRANSACTION_ID"
    ),

    (
        F.col("card_token").isNull(),
        "MISSING_CARD_TOKEN"
    ),

    (
        F.col("merchant_key").isNull(),
        "MISSING_MERCHANT_KEY"
    ),

    (
        F.col("amount").isNull()
        | (F.col("amount") <= 0),
        "INVALID_TRANSACTION_AMOUNT"
    ),

    (
        F.col("transaction_timestamp").isNull(),
        "MISSING_TRANSACTION_TIMESTAMP"
    ),

    (
        F.col("transaction_category").isNull(),
        "MISSING_TRANSACTION_CATEGORY"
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


silver_transactions, rejected_transactions = classify_records(
    transactions,
    "transactions",
    "transaction_id",
    "ingested_at",
    transaction_rules
)

# COMMAND ----------

# DBTITLE 1,Consolidate quarantine records
quarantined_records = reduce(

    lambda left, right: left.unionByName(right),

    [
        rejected_cardholders,
        rejected_merchants,
        rejected_transactions
    ]
)

# COMMAND ----------

# DBTITLE 1,Write Silver Delta tables
def save_initial_snapshot(df, target_table):

    if spark.catalog.tableExists(target_table):

        other_snapshots = (
            spark.table(target_table)
            .filter(
                F.col("_snapshot_id").isNull()
                | (
                    F.col("_snapshot_id") != SNAPSHOT_ID
                )
            )
            .limit(1)
            .count()
        )

        if other_snapshots > 0:

            raise RuntimeError(
                f"Refusing to overwrite historical data: "
                f"{target_table}"
            )

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    print(f"Table saved successfully: {target_table}")


save_initial_snapshot(
    silver_cardholders,
    f"{SILVER}.cardholders"
)

save_initial_snapshot(
    silver_merchants,
    f"{SILVER}.merchants"
)

save_initial_snapshot(
    silver_transactions,
    f"{SILVER}.transactions"
)

save_initial_snapshot(
    quarantined_records,
    f"{SILVER}.quarantined_records"
)

# COMMAND ----------

# DBTITLE 1,Create data quality audit records
audit_results = []

for table_name in [
    "cardholders",
    "merchants",
    "transactions"
]:

    source_count = (
        spark.table(f"{BRONZE}.{table_name}")
        .filter(F.col("_snapshot_id") == SNAPSHOT_ID)
        .count()
    )

    accepted_count = (
        spark.table(f"{SILVER}.{table_name}")
        .filter(F.col("_snapshot_id") == SNAPSHOT_ID)
        .count()
    )

    rejected_count = (
        spark.table(f"{SILVER}.quarantined_records")
        .filter(
            (F.col("source_table") == table_name)
            & (F.col("_snapshot_id") == SNAPSHOT_ID)
        )
        .count()
    )

    if source_count != accepted_count + rejected_count:

        status = "FAIL"

    elif rejected_count > 0:

        status = "QUARANTINED"

    else:

        status = "PASS"

    audit_results.append((
        table_name,
        source_count,
        accepted_count,
        rejected_count,
        status,
        SNAPSHOT_ID
    ))


audit_df = spark.createDataFrame(

    audit_results,

    """
        table_name STRING,
        source_count LONG,
        accepted_count LONG,
        rejected_count LONG,
        status STRING,
        _snapshot_id STRING
    """

).withColumn(
    "audited_at",
    F.current_timestamp()
)


save_initial_snapshot(
    audit_df,
    f"{CONTROL}.data_quality_results"
)

display(audit_df)

# COMMAND ----------

# DBTITLE 1,Validate quarantine table
display(
    spark.table(
        f"{SILVER}.quarantined_records"
    )
)

# COMMAND ----------

# DBTITLE 1,Financial reconciliation
def calculate_metrics(table_name):

    return (
        spark.table(table_name)
        .filter(F.col("_snapshot_id") == SNAPSHOT_ID)
        .agg(

            F.count("*").alias("total_records"),

            F.countDistinct("transaction_id")
            .alias("unique_transactions"),

            F.sum("amount").alias("total_amount"),

            F.sum(
                F.when(F.col("is_fraud"), 1)
                .otherwise(0)
            ).alias("fraud_count")

        )
        .first()
    )


bronze_metrics = calculate_metrics(
    f"{BRONZE}.transactions"
)

silver_metrics = calculate_metrics(
    f"{SILVER}.transactions"
)


display(
    spark.createDataFrame([
        ("BRONZE", *bronze_metrics),
        ("SILVER", *silver_metrics)
    ], [
        "layer",
        "total_records",
        "unique_transactions",
        "total_amount",
        "fraud_count"
    ])
)


assert bronze_metrics == silver_metrics, (
    "Bronze-to-Silver reconciliation difference detected. "
    "Review the quarantine table."
)

assert all(
    record[4] == "PASS"
    for record in audit_results
), "Data quality checks require investigation"

print("Silver financial reconciliation passed.")
print("All Silver data quality checks passed.")