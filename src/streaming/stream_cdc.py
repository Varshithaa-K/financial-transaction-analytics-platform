import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_PATH = "/data/cdc"

RAW_PATH = f"{BASE_PATH}/raw_events"

MONITORING_PATH = f"{BASE_PATH}/monitoring_events"

RAW_CHECKPOINT = f"{BASE_PATH}/checkpoints/raw_events"

MONITORING_CHECKPOINT = (
    f"{BASE_PATH}/checkpoints/monitoring_events"
)

EXPORT_PATH = f"{BASE_PATH}/export"


def create_spark():

    return (
        SparkSession.builder
        .appName("FinFlow-CDC-Streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.sql.parquet.outputTimestampType",
            "TIMESTAMP_MICROS"
        )
        .getOrCreate()
    )


def read_kafka(spark):

    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            "kafka:29092"
        )
        .option(
            "subscribePattern",
            r"finflow\.sparkov_source\.(cardholders|merchants|transactions)"
        )
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "10000")
        .load()
    )


def parse_events(df):

    events = (
        df.select(
            F.col("key").cast("string").alias("key_json"),
            F.col("value").cast("string").alias("value_json"),
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_timestamp")
        )
        .withColumn(
            "payload",
            F.coalesce(
                F.get_json_object("value_json", "$.payload"),
                F.col("value_json")
            )
        )
        .withColumn(
            "op",
            F.get_json_object("payload", "$.op")
        )
        .withColumn(
            "table_name",
            F.get_json_object("payload", "$.source.table")
        )
        .withColumn(
            "source_lsn",
            F.get_json_object(
                "payload",
                "$.source.lsn"
            ).cast("long")
        )
        .withColumn(
            "source_txid",
            F.get_json_object(
                "payload",
                "$.source.txId"
            ).cast("long")
        )
        .withColumn(
            "transaction_order",
            F.get_json_object(
                "payload",
                "$.transaction.total_order"
            ).cast("long")
        )
        .withColumn(
            "source_ts_ms",
            F.get_json_object(
                "payload",
                "$.source.ts_ms"
            ).cast("long")
        )
        .withColumn(
            "event_time",
            F.timestamp_millis("source_ts_ms")
        )
        .withColumn(
            "before_json",
            F.get_json_object("payload", "$.before")
        )
        .withColumn(
            "after_json",
            F.get_json_object("payload", "$.after")
        )
        .withColumn(
            "event_id",
            F.when(
                F.col("source_lsn").isNotNull()
                & F.col("source_txid").isNotNull()
                & F.col("transaction_order").isNotNull()
                & F.col("key_json").isNotNull()
                & F.col("op").isNotNull(),

                F.sha2(
                    F.concat_ws(
                        "|",
                        "topic",
                        F.col("source_lsn").cast("string"),
                        F.col("source_txid").cast("string"),
                        F.col("transaction_order").cast("string"),
                        "key_json",
                        "op"
                    ),
                    256
                )
            )
        )
        .withColumn(
            "stream_ingested_at",
            F.current_timestamp()
        )
        .drop("payload")
    )

    return events


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--continuous",
        action="store_true"
    )

    args = parser.parse_args()

    spark = create_spark()

    spark.sparkContext.setLogLevel("WARN")

    raw_events = parse_events(
        read_kafka(spark)
    )

    # Preserve every CDC event.
    # No watermark filtering on the authoritative raw stream.

    raw_writer = (
        raw_events.writeStream
        .format("parquet")
        .outputMode("append")
        .option(
            "checkpointLocation",
            RAW_CHECKPOINT
        )
        .option("path", RAW_PATH)
    )

    if args.continuous:

        query = (
            raw_writer
            .trigger(processingTime="10 seconds")
            .start()
        )

        query.awaitTermination()

        return

    raw_query = (
        raw_writer
        .trigger(availableNow=True)
        .start()
    )

    raw_query.awaitTermination()

    raw_batch = spark.read.parquet(RAW_PATH)

    # Separate event-time monitoring stream.

    monitoring_events = (
        spark.readStream
        .schema(raw_batch.schema)
        .parquet(RAW_PATH)
        .filter(
            F.col("event_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("op").isin("c", "u", "d")
        )
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )

    monitoring_query = (
        monitoring_events.writeStream
        .format("parquet")
        .outputMode("append")
        .option(
            "checkpointLocation",
            MONITORING_CHECKPOINT
        )
        .option("path", MONITORING_PATH)
        .trigger(availableNow=True)
        .start()
    )

    monitoring_query.awaitTermination()

    monitoring_batch = spark.read.parquet(
        MONITORING_PATH
    )

    raw_batch.groupBy(
        "table_name", "op"
    ).count().orderBy(
        "table_name", "op"
    ).show()

    metrics = {
        "raw_events": raw_batch.count(),
        "distinct_event_ids": (
            raw_batch.select("event_id")
            .distinct()
            .count()
        ),
        "invalid_event_ids": (
            raw_batch.filter(
                F.col("event_id").isNull()
            ).count()
        ),
        "monitoring_events": monitoring_batch.count()
    }

    print(json.dumps(metrics, indent=4))

    assert metrics["invalid_event_ids"] == 0

    # Export a single portable Parquet file
    # for the Databricks landing volume.

    (
        raw_batch.coalesce(1)
        .write
        .mode("overwrite")
        .parquet(EXPORT_PATH)
    )

    print("CDC export completed successfully.")

    spark.stop()


if __name__ == "__main__":
    main()