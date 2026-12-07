# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Warehouse Inventory CDC Pipeline
# MAGIC - Generates simulated CDC JSON events (`INSERT`, `UPDATE`, `DELETE`) into `/Volumes/workspace/bronze/landing_inventory/`.
# MAGIC - Ingests raw CDC log into `workspace.bronze.warehouse_inventory_cdc` via Auto Loader.
# MAGIC - Applies CDC changes into `workspace.silver.warehouse_inventory` using `MERGE INTO`.

# COMMAND ----------

import json
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.window import Window

LANDING_INV_PATH = "/Volumes/workspace/bronze/landing_inventory"
CKPT_INV_PATH    = "/Volumes/workspace/bronze/checkpoints/inventory"
BRONZE_INV       = "workspace.bronze.warehouse_inventory_cdc"
SILVER_INV       = "workspace.silver.warehouse_inventory"

now = datetime.now(timezone.utc)

# Generate a CDC batch (includes INSERTs, an UPDATE, and a DELETE)
cdc_events = [
    {"warehouse_id": "WH-MUM-01", "product_id": "PRD-1001", "available_stock": 120, "reorder_level": 50,  "operation": "INSERT", "updated_at": now.isoformat()},
    {"warehouse_id": "WH-MUM-01", "product_id": "PRD-1002", "available_stock": 30,  "reorder_level": 40,  "operation": "INSERT", "updated_at": now.isoformat()},
    {"warehouse_id": "WH-PUN-02", "product_id": "PRD-1003", "available_stock": 200, "reorder_level": 60,  "operation": "INSERT", "updated_at": now.isoformat()},
    {"warehouse_id": "WH-DEL-03", "product_id": "PRD-1004", "available_stock": 15,  "reorder_level": 25,  "operation": "INSERT", "updated_at": now.isoformat()},
    # Simulate an immediate stock update for WH-MUM-01 / PRD-1001
    {"warehouse_id": "WH-MUM-01", "product_id": "PRD-1001", "available_stock": 95,  "reorder_level": 50,  "operation": "UPDATE", "updated_at": now.isoformat()},
    # Simulate discontinuing PRD-1004 at WH-DEL-03
    {"warehouse_id": "WH-DEL-03", "product_id": "PRD-1004", "available_stock": 0,   "reorder_level": 25,  "operation": "DELETE", "updated_at": now.isoformat()},
]

file_path = f"{LANDING_INV_PATH}/inv_cdc_{now.strftime('%Y%m%d_%H%M%S')}.json"
dbutils.fs.put(file_path, "\n".join(json.dumps(e) for e in cdc_events), overwrite=True)
print(f"Wrote {len(cdc_events)} CDC events to {file_path}")

# COMMAND ----------

# 1. BRONZE: Auto Loader ingestion of raw CDC log
bronze_cdc_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CKPT_INV_PATH}/schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(LANDING_INV_PATH)
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_cdc_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CKPT_INV_PATH}/bronze_ckpt")
    .trigger(availableNow=True)
    .toTable(BRONZE_INV)
    .awaitTermination()
)

# COMMAND ----------

# 2. SILVER: Deduplicate to latest CDC event per (warehouse_id, product_id) and apply MERGE INTO
w = Window.partitionBy("warehouse_id", "product_id").orderBy(
    F.col("updated_at").desc(),
    F.when(F.col("operation") == "DELETE", 3)
     .when(F.col("operation") == "UPDATE", 2)
     .otherwise(1).desc()
)

latest_cdc_df = (
    spark.table(BRONZE_INV)
    .withColumn("updated_at", F.to_timestamp("updated_at"))
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn("needs_reorder", F.col("available_stock") <= F.col("reorder_level"))
    .withColumn("silver_updated_at", F.current_timestamp())
)

if not spark.catalog.tableExists(SILVER_INV):
    (
        latest_cdc_df
        .filter(F.col("operation") != "DELETE")
        .drop("operation")
        .write.format("delta").mode("overwrite").saveAsTable(SILVER_INV)
    )
else:
    latest_cdc_df.createOrReplaceTempView("_inv_cdc_stg")
    spark.sql(f"""
        MERGE INTO {SILVER_INV} AS t
        USING _inv_cdc_stg AS s
        ON t.warehouse_id = s.warehouse_id AND t.product_id = s.product_id
        WHEN MATCHED AND s.operation = 'DELETE' THEN DELETE
        WHEN MATCHED THEN UPDATE SET
            t.available_stock = s.available_stock,
            t.reorder_level = s.reorder_level,
            t.updated_at = s.updated_at,
            t.needs_reorder = s.needs_reorder,
            t.silver_updated_at = s.silver_updated_at
        WHEN NOT MATCHED AND s.operation != 'DELETE' THEN INSERT (
            warehouse_id, product_id, available_stock, reorder_level,
            updated_at, ingestion_timestamp, source_file_path, needs_reorder, silver_updated_at
        ) VALUES (
            s.warehouse_id, s.product_id, s.available_stock, s.reorder_level,
            s.updated_at, s.ingestion_timestamp, s.source_file_path, s.needs_reorder, s.silver_updated_at
        )
    """)

display(spark.table(SILVER_INV).orderBy("warehouse_id", "product_id"))

# COMMAND ----------

