# Databricks notebook source
# DBTITLE 1,Original controlled CDC scenario — validation only
# Run this only immediately after the recorded original five-event demo.
# The production-like processing task now points to 08_cdc_processing.
from decimal import Decimal
import hashlib
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "financial_lakehouse")
catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("Invalid catalog")

surviving = hashlib.md5(b"finflow-cdc-transaction-1").hexdigest()
deleted = hashlib.md5(b"finflow-cdc-transaction-2").hexdigest()
for name in ("silver.transactions", "gold.fact_transactions"):
    df = spark.table(f"{catalog}.{name}")
    metrics = df.agg(F.count("*").alias("n"), F.countDistinct("transaction_id").alias("unique"),
                     F.sum("amount").alias("amount"),
                     F.sum(F.col("is_fraud").cast("int")).alias("fraud")).first()
    assert tuple(metrics) == (1852398, 1852398, Decimal("129785760.26"), 9652)
    rows = df.filter(F.col("transaction_id") == surviving).collect()
    assert len(rows) == 1 and rows[0]["amount"] == Decimal("52.50")
    assert df.filter(F.col("transaction_id") == deleted).count() == 0
dim = spark.table(f"{catalog}.gold.dim_cardholder")
assert dim.count() == 1002
assert dim.filter(F.col("is_current")).count() == 999
assert dim.filter(F.col("is_current")).groupBy("card_token").count().filter("count != 1").count() == 0
assert spark.table(f"{catalog}.gold.fact_transactions").filter(F.col("transaction_id") == surviving).first()["cardholder_sk"] == 1002
print("Original five-event demo verified; no tables were modified.")
