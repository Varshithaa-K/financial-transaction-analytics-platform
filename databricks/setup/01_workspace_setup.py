# Databricks notebook source
# DBTITLE 1,Verify the workspace
display(spark.sql("SHOW CATALOGS"))

# COMMAND ----------

# DBTITLE 1,Verify the workspace
display(
    spark.sql("""
        SELECT
            current_catalog() AS catalog,
            current_schema() AS schema
    """)
)

# COMMAND ----------

# DBTITLE 1,Create the project catalog
import re
dbutils.widgets.text("catalog", "financial_lakehouse")
CATALOG = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CATALOG):
    raise ValueError("Invalid catalog name")

spark.sql(f"""
    CREATE CATALOG IF NOT EXISTS {CATALOG}
    COMMENT 'Financial Transaction Analytics Platform'
""")

print(f"Catalog created: {CATALOG}")

# COMMAND ----------

# DBTITLE 1,Create the schemas
schemas = {
    "landing": "Source files and ingestion checkpoints",
    "bronze": "Raw ingested source records",
    "silver": "Cleaned and validated data",
    "gold": "Dimensional models and analytics",
    "control": "Watermarks, audit and reconciliation"
}

for schema_name, description in schemas.items():
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS
        {CATALOG}.{schema_name}
        COMMENT '{description}'
    """)

    print(f"Schema created: {schema_name}")

# COMMAND ----------

# DBTITLE 1,Create Unity Catalog Volumes
volumes = {
    "historical_files": "Initial historical data extracts",
    "incremental_files": "Incremental batch extracts",
    "cdc_files": "Change data capture micro-batch files",
    "checkpoints": "Persistent streaming checkpoints"
}

for volume_name, description in volumes.items():
    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS
        {CATALOG}.landing.{volume_name}
        COMMENT '{description}'
    """)

    print(f"Volume created: {volume_name}")

# COMMAND ----------

# DBTITLE 1,Validate the setup
display(
    spark.sql(
        f"SHOW SCHEMAS IN {CATALOG}"
    )
)

# COMMAND ----------

# DBTITLE 1,Validate the setup
display(
    spark.sql(
        f"SHOW VOLUMES IN {CATALOG}.landing"
    )
)