# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Medallion Schemas & Landing Volumes Setup
# MAGIC Creates the Unity Catalog schemas and Managed Volumes required for the end-to-end Lakehouse architecture.

# COMMAND ----------

CATALOG = "workspace"

SCHEMAS = [
    ("bronze", "Raw ingested data with ingestion metadata"),
    ("silver", "Cleansed, validated, and standardized Delta tables"),
    ("gold", "Business-ready star schema and analytical KPIs"),
    ("quarantine", "Invalid and rejected records captured by data quality checks")
]

for schema_name, comment in SCHEMAS:
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema_name}
        COMMENT '{comment}'
    """)
    print(f"Schema ready: {CATALOG}.{schema_name}")

# COMMAND ----------

# Create Managed Volumes under bronze for upcoming non-CSV sources and streaming state
VOLUMES = [
    ("landing_gps", "Simulated real-time vehicle GPS JSON events"),
    ("landing_weather", "Weather API JSON payloads"),
    ("landing_inventory", "Warehouse inventory incremental/CDC JSON files"),
    ("checkpoints", "Auto Loader and Structured Streaming checkpoints & schema locations")
]

for vol_name, comment in VOLUMES:
    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.{vol_name}
        COMMENT '{comment}'
    """)
    print(f"Volume ready: /Volumes/{CATALOG}/bronze/{vol_name}/")

# COMMAND ----------

# Verify schemas and volumes
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
display(spark.sql(f"SHOW VOLUMES IN {CATALOG}.bronze"))

# COMMAND ----------

