# Databricks notebook source
# DBTITLE 1,Reusable bounded CDC processor
"""Single-writer CDC demo. Preserves raw events, rejects unsupported/stale changes,
and commits event progress only after target verification. No fixed scenario totals."""
import json
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

KEYS = {"transactions": "transaction_id", "cardholders": "card_token", "merchants": "merchant_key"}


class RejectedEvent(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise RejectedEvent(message)


def text(value, mandatory=True):
    value = value.strip() if isinstance(value, str) else None
    if mandatory:
        require(bool(value), "Missing required text value")
    return value or None


def timestamp(value, with_zone=False):
    # Debezium PostgreSQL timestamp-without-time-zone uses epoch microseconds;
    # timestamptz is ISO-8601. Spark session is UTC.
    try:
        if isinstance(value, int) and not isinstance(value, bool):
            from datetime import timedelta
            dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=value)
        else:
            dt = datetime.fromisoformat(str(value))
            if dt.tzinfo is None:
                require(not with_zone, "Expected timestamp with timezone")
                dt = dt.replace(tzinfo=timezone.utc)
        dt = dt.astimezone(timezone.utc)
        return dt.isoformat() if with_zone else dt.replace(tzinfo=None).isoformat(sep=" ")
    except (ValueError, OverflowError, TypeError) as exc:
        raise RejectedEvent("Invalid timestamp") from exc


def decode(event):
    table = event.get("table_name")
    op = event.get("op")
    require(table in KEYS and op in ("c", "u", "d"), "Unsupported table or operation")
    require(bool(re.fullmatch(r"[0-9a-f]{64}", str(event.get("event_id")))) and event.get("source_lsn") is not None
            and event.get("transaction_order") is not None and event.get("event_time") is not None,
            "Invalid event identity or source ordering")
    try:
        key_object = json.loads(event["key_json"])
        key_object = key_object.get("payload", key_object)
        key = text(key_object[KEYS[table]])
        record = json.loads(event["before_json"] if op == "d" else event["after_json"])
        require(isinstance(record, dict) and text(record.get(KEYS[table])) == key, "Payload/key mismatch")
    except (TypeError, KeyError, AttributeError, json.JSONDecodeError) as exc:
        raise RejectedEvent("Invalid CDC key or payload") from exc
    if op == "d":
        require(table == "transactions", "Dimension deletion requires a separate retention policy")
        return key, {}
    if table == "transactions":
        try:
            amount = Decimal(str(record["amount"]))
            require(amount.is_finite() and 0 < amount < Decimal("10000000000000000")
                    and amount == amount.quantize(Decimal("0.01")), "Invalid amount")
            require(type(record["is_fraud"]) is bool, "Invalid fraud indicator")
            number = int(record["source_row_number"])
            require(number >= 0, "Invalid source row")
            return key, {
                "transaction_id": key, "card_token": text(record.get("card_token")),
                "merchant_key": text(record.get("merchant_key")),
                "transaction_category": text(record.get("transaction_category")).lower(),
                "amount": amount, "is_fraud": record["is_fraud"],
                "transaction_timestamp": timestamp(record["transaction_timestamp"]),
                "source_file": text(record.get("source_file")), "source_row_number": number,
                "ingested_at": timestamp(record["ingested_at"], True)
            }
        except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
            raise RejectedEvent("Invalid transaction payload") from exc
    attrs = {
        KEYS[table]: key, "first_seen_at": timestamp(record.get("first_seen_at")),
        "last_seen_at": timestamp(record.get("last_seen_at")),
        "updated_at": timestamp(record.get("updated_at"), True)
    }
    require(attrs["first_seen_at"] <= attrs["last_seen_at"], "Invalid activity timestamps")
    if table == "cardholders":
        state = text(record.get("state"), False)
        attrs.update(city=text(record.get("city"), False), state=state.upper() if state else None,
                     occupation=text(record.get("occupation"), False))
    else:
        attrs["merchant_name"] = text(record.get("merchant_name"))
    return key, attrs


def event_order(event):
    # Source position, not ingestion timestamp or cross-topic Kafka offset.
    return int(event["source_lsn"]), int(event["transaction_order"])


def check_order(incoming, previous):
    if previous is not None:
        require(incoming > previous, "Stale or ambiguous event ordering; manual review required")


def same_attributes(old, new):
    return all(old.get(field) == new.get(field) for field in ("city", "state", "occupation"))


def run(spark, dbutils):
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    dbutils.widgets.text("catalog", "financial_lakehouse")
    dbutils.widgets.text("batch_id", "")
    dbutils.widgets.text("max_events", "500")
    catalog = dbutils.widgets.get("catalog")
    batch_id = dbutils.widgets.get("batch_id")
    max_events = int(dbutils.widgets.get("max_events"))
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("Invalid catalog")
    if not re.fullmatch(r"cdc_[0-9]{12}_[0-9a-f]{16}", batch_id):
        raise ValueError("Pass a valid immutable outbox batch ID")
    if not 1 <= max_events <= 10000:
        raise ValueError("max_events must be between 1 and 10000")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    root = f"/Volumes/{catalog}/landing/cdc_files/{batch_id}"
    manifest = json.loads(dbutils.fs.head(f"{root}/manifest.json", 100000))
    if manifest["batch_id"] != batch_id or not 0 < manifest["row_count"] <= max_events:
        raise ValueError("Invalid batch manifest or batch above safety limit")
    files = [item["name"] for item in manifest["files"]]
    if not files or len(files) != len(set(files)) or any(not re.fullmatch(r"part-[\w.-]+\.parquet", name) for name in files):
        raise ValueError("Invalid Parquet manifest")
    landing = spark.read.parquet(*[f"{root}/{name}" for name in files]).withColumn(
        "_bronze_ingested_at", F.current_timestamp())
    if landing.count() != manifest["row_count"]:
        raise ValueError("Landing row count does not match the manifest")

    bronze = f"{catalog}.bronze.cdc_events"
    silver_log = f"{catalog}.silver.cdc_events"
    legacy = f"{catalog}.control.cdc_applied_events"
    progress = f"{catalog}.control.cdc_event_progress"
    quarantine = f"{catalog}.silver.cdc_quarantine"
    fact = f"{catalog}.gold.fact_transactions"
    silver_tx = f"{catalog}.silver.transactions"
    card_dim = f"{catalog}.gold.dim_cardholder"
    merch_dim = f"{catalog}.gold.dim_merchant"
    cat_dim = f"{catalog}.gold.dim_category"
    date_dim = f"{catalog}.gold.dim_date"

    def stage(df, target):
        # Explicit typed projection for the existing workspace's schema.
        return df.select(*spark.table(target).columns)

    def merge(df, target, keys, update=False):
        if not spark.catalog.tableExists(target):
            df.limit(0).createOrReplaceTempView("finflow_empty_stage")
            spark.sql(f"CREATE TABLE IF NOT EXISTS {target} USING DELTA AS SELECT * FROM finflow_empty_stage")
        df = stage(df, target)
        df.createOrReplaceTempView("finflow_cdc_stage")
        condition = " AND ".join(f"t.`{key}`=s.`{key}`" for key in keys)
        update_sql = "WHEN MATCHED THEN UPDATE SET *" if update else ""
        spark.sql(f"""MERGE INTO {target} t USING finflow_cdc_stage s ON {condition}
                     {update_sql} WHEN NOT MATCHED THEN INSERT *""")

    def values(target, data):
        fields = spark.table(target).schema.fields
        absent = [field.name for field in fields if field.name not in data]
        if absent:
            raise RuntimeError(f"Missing staging columns: {absent}")
        return spark.range(1).select(*[
            F.lit(data[field.name].isoformat(sep=" ") if isinstance(data[field.name], datetime) else data[field.name]).cast(field.dataType).alias(field.name) for field in fields
        ])

    def one(table, condition, allow_missing=False):
        rows = spark.table(table).filter(condition).limit(2).collect()
        require(len(rows) <= 1 and (allow_missing or len(rows) == 1), f"Missing or nonunique key in {table}")
        return rows[0].asDict() if rows else None

    def next_sk(table, field):
        return int(spark.table(table).agg(F.max(field)).first()[0] or 0) + 1

    def now():
        return datetime.now(timezone.utc).isoformat()

    def meta(e):
        return {"_source_file_path": f"kafka://{e['topic']}/{e['partition']}/{e['offset']}",
                "_source_file_name": e["topic"], "_source_file_modified_at": e["kafka_timestamp"],
                "_bronze_ingested_at": e["_bronze_ingested_at"], "_source_system": "postgresql_cdc",
                "_snapshot_id": e["event_id"], "_silver_processed_at": now()}

    def record_progress(e, key, batch, legacy_record=False):
        df = spark.createDataFrame(
            [(e["event_id"], e["table_name"], key, int(e["source_lsn"]),
              int(e["transaction_order"]), batch, "LEGACY" if legacy_record else "SUCCESS")],
            "event_id string, table_name string, business_key string, source_lsn long, transaction_order long, batch_id string, status string"
        ).withColumn("applied_at", F.current_timestamp())
        merge(df, progress, ["event_id"])

    def reject(e, reason):
        df = spark.createDataFrame(
            [(e.get("topic"), e.get("partition"), e.get("offset"), e.get("event_id"), batch_id, reason)],
            "topic string, partition int, offset long, event_id string, batch_id string, reason string"
        ).withColumn("quarantined_at", F.current_timestamp())
        merge(df, quarantine, ["topic", "partition", "offset"])

    # Store raw events by Kafka location; event-ID deduplication belongs to Silver.
    merge(landing.dropDuplicates(["topic", "partition", "offset"]), bronze, ["topic", "partition", "offset"])
    # Materialize a bounded batch on the driver; not intended for high-throughput production.
    rows = [r.asDict() for r in landing.orderBy("topic", "partition", "offset").collect()]
    decoded = {}
    for row in rows:
        try:
            key, payload = decode(row)
            identity = row["event_id"]
            if identity in decoded:
                require(decoded[identity][1:] == (key, payload), "Conflicting duplicate event")
            else:
                decoded[identity] = (row, key, payload)
        except RejectedEvent as exc:
            reject(row, str(exc))
            raise RuntimeError("CDC batch quarantined; no new target changes applied") from exc

    dedup = (landing.withColumn("_rank", F.row_number().over(
        Window.partitionBy("event_id").orderBy("topic", "partition", "offset")))
        .filter(F.col("_rank") == 1).drop("_rank")
        .withColumn("_silver_processed_at", F.current_timestamp()))
    if spark.catalog.tableExists(silver_log):
        fields = ("table_name", "op", "key_json", "before_json", "after_json", "source_lsn", "transaction_order")
        from functools import reduce
        conflict_condition = reduce(lambda a, b: a | b,
            [~F.col(f"n.{c}").eqNullSafe(F.col(f"o.{c}")) for c in fields])
        conflict = (dedup.alias("n").join(spark.table(silver_log).alias("o"), "event_id")
                    .filter(conflict_condition).select("n.*").limit(1).collect())
        if conflict:
            reject(conflict[0].asDict(), "Event ID already exists with a different payload")
            raise RuntimeError("Conflicting CDC event identity")
    merge(dedup, silver_log, ["event_id"])

    # Import the old successful demonstration audit exactly once per event.
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {progress} (
        event_id STRING, table_name STRING, business_key STRING, source_lsn BIGINT,
        transaction_order BIGINT, batch_id STRING, status STRING, applied_at TIMESTAMP
    ) USING DELTA""")
    if spark.catalog.tableExists(legacy):
        old = (spark.table(legacy).filter(F.col("status") == "SUCCESS")
               .select("event_id").distinct().join(spark.table(progress).select("event_id"), "event_id", "left_anti")
               .join(spark.table(silver_log), "event_id", "left"))
        old_rows = old.limit(max_events + 1).collect()
        if len(old_rows) > max_events:
            raise RuntimeError("Legacy audit migration exceeds the notebook safety limit")
        for r in old_rows:
            e = r.asDict()
            key, _ = decode(e)
            record_progress(e, key, "legacy_demo", legacy_record=True)

    def ensure_date(date):
        # Preserve a complete date spine even when a future transaction arrives.
        bounds = spark.table(date_dim).agg(F.min("full_date"), F.max("full_date")).first()
        from datetime import date as Date
        point = Date.fromisoformat(date)
        start = min(point, bounds[0]) if bounds[0] else point
        end = max(point, bounds[1]) if bounds[1] else point
        if bounds[0] == start and bounds[1] == end:
            return
        require((end - start).days <= 36525, "Date range exceeds safety limit")
        d = spark.range(1).select(F.explode(F.sequence(F.lit(start), F.lit(end))).alias("full_date"))
        d = (d.withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
               .withColumn("year", F.year("full_date")).withColumn("quarter", F.quarter("full_date"))
               .withColumn("month", F.month("full_date")).withColumn("month_name", F.date_format("full_date", "MMMM"))
               .withColumn("day_of_month", F.dayofmonth("full_date")).withColumn("day_name", F.date_format("full_date", "EEEE"))
               .withColumn("day_of_week", F.dayofweek("full_date")).withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7)))
        merge(d, date_dim, ["date_key"])

    def apply_card(e, key, payload):
        current = one(card_dim, (F.col("card_token") == key) & F.col("is_current"), allow_missing=True)
        applied = one(card_dim, F.col("_snapshot_id") == e["event_id"], allow_missing=True)
        if not applied:
            if current:
                require(timestamp(payload["updated_at"]) >= timestamp(current["updated_at"]), "Cardholder source timestamp regressed")
            if current and same_attributes(current, payload):
                # Update only metadata; do not open a new SCD2 version.
                update = {**current, "last_seen_at": payload["last_seen_at"], "updated_at": payload["updated_at"]}
                merge(values(card_dim, update), card_dim, ["cardholder_sk"], update=True)
            else:
                effective = timestamp(payload["updated_at"]) if current else payload["first_seen_at"]
                if current:
                    require(effective > timestamp(current["effective_from"]), "Out-of-order SCD2 effective time")
                    # No silent remapping of previously loaded facts to a retroactive new version.
                    newer_facts = spark.table(fact).filter(
                        (F.col("cardholder_sk") == current["cardholder_sk"]) &
                        (F.col("transaction_timestamp") >= F.lit(effective).cast("timestamp_ntz"))).limit(1).count()
                    require(newer_facts == 0, "Retroactive dimension change requires fact restatement")
                data = {**payload, "cardholder_sk": next_sk(card_dim, "cardholder_sk"),
                        "effective_from": effective, "effective_to": None, "is_current": True,
                        "history_source": "CDC", "_snapshot_id": e["event_id"], "_gold_created_at": now(),
                        "attribute_hash": None}
                inserted = values(card_dim, data).withColumn("attribute_hash", F.sha2(F.to_json(
                    F.struct("city", "state", "occupation"), {"ignoreNullFields": "false"}), 256))
                if current:
                    expired = (values(card_dim, current)
                               .withColumn("effective_to", F.lit(effective).cast("timestamp_ntz"))
                               .withColumn("is_current", F.lit(False))
                               .withColumn("merge_sk", F.col("cardholder_sk")))
                    staged = expired.unionByName(inserted.withColumn("merge_sk", F.lit(None).cast("long")))
                    staged.createOrReplaceTempView("finflow_scd_stage")
                    cs = spark.table(card_dim).columns
                    col_names = ", ".join(f"`{c}`" for c in cs)
                    col_values = ", ".join(f"s.`{c}`" for c in cs)
                    spark.sql(f"""MERGE INTO {card_dim} t USING finflow_scd_stage s ON t.cardholder_sk=s.merge_sk
                       WHEN MATCHED AND t.is_current THEN UPDATE SET t.effective_to=s.effective_to, t.is_current=false
                       WHEN NOT MATCHED AND s.merge_sk IS NULL THEN INSERT ({col_names}) VALUES ({col_values})""")
                else:
                    merge(inserted, card_dim, ["cardholder_sk"])
        silver_card = f"{catalog}.silver.cardholders"
        merge(values(silver_card, {**payload, **meta(e)}), silver_card, ["card_token"], update=True)
        check = one(card_dim, (F.col("card_token") == key) & F.col("is_current"))
        require(same_attributes(check, payload), "Cardholder state validation failed")

    def apply_merchant(e, key, payload):
        old = one(merch_dim, F.col("merchant_key") == key, allow_missing=True)
        if old:
            require(timestamp(payload["updated_at"]) >= timestamp(old["updated_at"]), "Merchant source timestamp regressed")
        data = {**payload, "merchant_sk": old["merchant_sk"] if old else next_sk(merch_dim, "merchant_sk"),
                "_snapshot_id": e["event_id"], "_gold_created_at": old["_gold_created_at"] if old else now()}
        merge(values(merch_dim, data), merch_dim, ["merchant_key"], update=True)
        target = f"{catalog}.silver.merchants"
        merge(values(target, {**payload, **meta(e)}), target, ["merchant_key"], update=True)

    def apply_transaction(e, key, payload):
        if e["op"] == "d":
            for table in (silver_tx, fact):
                spark.range(1).select(F.lit(key).alias("transaction_id")).createOrReplaceTempView("finflow_delete")
                spark.sql(f"MERGE INTO {table} t USING finflow_delete s ON t.transaction_id=s.transaction_id WHEN MATCHED THEN DELETE")
                require(spark.table(table).filter(F.col("transaction_id") == key).count() == 0, "Delete validation failed")
            return
        ts = F.lit(payload["transaction_timestamp"]).cast("timestamp_ntz")
        card = one(card_dim, (F.col("card_token") == payload["card_token"]) &
                   (F.col("effective_from") <= ts) & (F.col("effective_to").isNull() | (ts < F.col("effective_to"))))
        merchant = one(merch_dim, F.col("merchant_key") == payload["merchant_key"])
        category = one(cat_dim, F.col("category_name") == payload["transaction_category"], allow_missing=True)
        if not category:
            data = {"category_sk": next_sk(cat_dim, "category_sk"), "category_name": payload["transaction_category"],
                    "_snapshot_id": e["event_id"], "_gold_created_at": now()}
            merge(values(cat_dim, data), cat_dim, ["category_name"])
            category = one(cat_dim, F.col("category_name") == payload["transaction_category"])
        date = payload["transaction_timestamp"][:10]
        ensure_date(date)
        date_row = one(date_dim, F.col("full_date") == F.lit(date).cast("date"))
        silver_data = {**payload, **meta(e)}
        gold_data = {**payload, "cardholder_sk": card["cardholder_sk"], "merchant_sk": merchant["merchant_sk"],
                     "category_sk": category["category_sk"], "date_key": date_row["date_key"],
                     "source_ingested_at": payload["ingested_at"], "_snapshot_id": e["event_id"], "_gold_loaded_at": now()}
        merge(values(silver_tx, silver_data), silver_tx, ["transaction_id"], update=True)
        merge(values(fact, gold_data), fact, ["transaction_id"], update=True)
        for table in (silver_tx, fact):
            check = one(table, F.col("transaction_id") == key)
            require(check["amount"] == payload["amount"] and check["is_fraud"] == payload["is_fraud"],
                    "Transaction value validation failed")

    # Idempotency: skip committed events; retry a partial event until both targets are consistent.
    counts = {"applied": 0, "already_applied": 0}
    for e, key, payload in sorted(decoded.values(), key=lambda v: (*event_order(v[0]), v[0]["event_id"])):
        if one(progress, F.col("event_id") == e["event_id"], allow_missing=True):
            counts["already_applied"] += 1
            continue
        previous = (spark.table(progress).filter((F.col("table_name") == e["table_name"]) & (F.col("business_key") == key))
                    .orderBy(F.col("source_lsn").desc(), F.col("transaction_order").desc()).limit(1).collect())
        try:
            check_order(event_order(e), event_order(previous[0].asDict()) if previous else None)
            {"cardholders": apply_card, "merchants": apply_merchant, "transactions": apply_transaction}[e["table_name"]](e, key, payload)
        except RejectedEvent as exc:
            reject(e, str(exc))
            raise RuntimeError("CDC event quarantined; batch requires review") from exc
        record_progress(e, key, batch_id)
        counts["applied"] += 1

    def metrics(table):
        return spark.table(table).agg(F.count("*"), F.countDistinct("transaction_id"), F.sum("amount"),
                                      F.sum(F.col("is_fraud").cast("int"))).first()
    s, g = metrics(silver_tx), metrics(fact)
    if tuple(s) != tuple(g) or g[0] != g[1]:
        raise RuntimeError("Silver/Gold reconciliation failed")
    print(json.dumps({**counts, "batch_id": batch_id, "transactions": g[0],
                      "total_amount": str(g[2]), "fraud_count": g[3]}))


# Databricks executes this notebook with spark and dbutils already available.
if "spark" in globals() and "dbutils" in globals():
    run(spark, dbutils)
