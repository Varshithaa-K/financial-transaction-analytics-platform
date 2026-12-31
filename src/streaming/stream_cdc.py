import argparse
import json
import hashlib
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_PATH = "/data/cdc"

RAW_PATH = f"{BASE_PATH}/raw_events"

MONITORING_PATH = f"{BASE_PATH}/monitoring_events"

RAW_CHECKPOINT = f"{BASE_PATH}/checkpoints/raw_events"

MONITORING_CHECKPOINT = (
    f"{BASE_PATH}/checkpoints/monitoring_events"
)

EXPORT_PATH = f"{BASE_PATH}/outbox_v2"
EXPORT_CHECKPOINT = f"{BASE_PATH}/checkpoints/export_v2"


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
            F.expr("try_cast(get_json_object(payload, '$.source.lsn') AS BIGINT)")
        )
        .withColumn(
            "source_txid",
            F.expr("try_cast(get_json_object(payload, '$.source.txId') AS BIGINT)")
        )
        .withColumn(
            "transaction_order",
            F.expr("try_cast(get_json_object(payload, '$.transaction.total_order') AS BIGINT)")
        )
        .withColumn(
            "source_ts_ms",
            F.expr("try_cast(get_json_object(payload, '$.source.ts_ms') AS BIGINT)")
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

    # A separate checkpoint exports only newly discovered raw files.
    # Existing raw checkpoint and raw history remain untouched.
    if not list(Path(RAW_PATH).glob("*.parquet")):
        print("No CDC data available; nothing to export.")
        spark.stop()
        return

    monitoring_events = (
        spark.readStream.schema(raw_events.schema).parquet(RAW_PATH)
        .filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
                & F.col("op").isin("c", "u", "d"))
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    monitoring_events.writeStream.format("parquet").outputMode("append").option(
        "checkpointLocation", MONITORING_CHECKPOINT
    ).option("path", MONITORING_PATH).trigger(availableNow=True).start().awaitTermination()

    def export_batch(df, batch_number):
        count = df.count()
        if count == 0:
            return
        limit = int(os.getenv("FINFLOW_CDC_MAX_EVENTS", "500"))
        if count > limit:
            raise RuntimeError(f"Outbox batch contains {count} events; configured safety limit is {limit}")
        coords = [tuple(r) for r in df.select("topic", "partition", "offset").orderBy("topic", "partition", "offset").collect()]
        batch_id = f"cdc_{batch_number:012d}_" + hashlib.sha256(
            json.dumps(coords, separators=(",", ":")).encode()
        ).hexdigest()[:16]
        target = Path(EXPORT_PATH) / batch_id
        if (target / "manifest.json").exists():
            print(f"Existing immutable export preserved: {batch_id}")
            return
        # Only an uncommitted incomplete export is overwritten.
        df.coalesce(1).write.mode("overwrite").parquet(str(target))
        files = sorted(target.glob("*.parquet"))
        if len(files) != 1:
            raise RuntimeError("Expected exactly one Parquet part")
        manifest = {"batch_id": batch_id, "row_count": count, "files": [
            {"name": file.name, "size_bytes": file.stat().st_size,
             "sha256": hashlib.sha256(file.read_bytes()).hexdigest()} for file in files
        ]}
        tmp = target / "manifest.json.tmp"
        tmp.write_text(json.dumps(manifest, indent=2))
        tmp.replace(target / "manifest.json")
        print(f"Exported {batch_id}: {count} events")

    (spark.readStream.schema(raw_events.schema).parquet(RAW_PATH)
        .writeStream.foreachBatch(export_batch)
        .option("checkpointLocation", EXPORT_CHECKPOINT)
        .trigger(availableNow=True).start().awaitTermination())
    spark.stop()


if __name__ == "__main__":
    main()