# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — GPS Auto Loader & Live Fleet Monitoring
# MAGIC 1. **Bronze (`workspace.bronze.gps_events`)**: Incremental Auto Loader ingestion with schema evolution and `_rescued_data`.
# MAGIC 2. **Silver (`workspace.silver.gps_events`)**: Streaming deduplication + event-time watermarking + coordinate validation.
# MAGIC 3. **Gold View (`workspace.gold.live_fleet_status`)**: Latest known vehicle location and operational status.

# COMMAND ----------

from pyspark.sql import functions as F

LANDING_GPS_PATH = "/Volumes/workspace/bronze/landing_gps"
CHECKPOINT_BASE  = "/Volumes/workspace/bronze/checkpoints/gps"

BRONZE_GPS = "workspace.bronze.gps_events"
SILVER_GPS = "workspace.silver.gps_events"

# COMMAND ----------

# 1. BRONZE: Auto Loader (cloudFiles) with Schema Evolution & Rescued Data
bronze_stream_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/bronze_schema")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("rescuedDataColumn", "_rescued_data")
    .load(LANDING_GPS_PATH)
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

bronze_query = (
    bronze_stream_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze_ckpt")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(BRONZE_GPS)
)
bronze_query.awaitTermination()

print(f"Bronze GPS total rows: {spark.table(BRONZE_GPS).count():,}")

# COMMAND ----------

# 2. SILVER: Streaming Deduplication + Event-Time Watermark + Coordinate Bounds Check
silver_stream_df = (
    spark.readStream
    .table(BRONZE_GPS)
    .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    .filter(
        F.col("vehicle_id").isNotNull()
        & F.col("latitude").between(-90, 90)
        & F.col("longitude").between(-180, 180)
    )
    .withWatermark("event_timestamp", "30 minutes")
    .dropDuplicates(["event_id", "event_timestamp"])
    .withColumn("silver_processed_at", F.current_timestamp())
)

silver_query = (
    silver_stream_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/silver_ckpt")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(SILVER_GPS)
)
silver_query.awaitTermination()

print(f"Silver GPS deduplicated rows: {spark.table(SILVER_GPS).count():,}")

# COMMAND ----------

# 3. LIVE FLEET MONITORING: Latest location per vehicle + status classification
spark.sql(f"""
CREATE OR REPLACE VIEW workspace.gold.live_fleet_status AS
WITH ranked_events AS (
    SELECT
        vehicle_id,
        shipment_id,
        route,
        latitude,
        longitude,
        speed_kmh,
        event_timestamp,
        ROUND((unix_timestamp(current_timestamp()) - unix_timestamp(event_timestamp)) / 60.0, 1) AS mins_since_last_signal,
        ROW_NUMBER() OVER (PARTITION BY vehicle_id ORDER BY event_timestamp DESC) AS rn
    FROM {SILVER_GPS}
)
SELECT
    vehicle_id,
    shipment_id,
    route,
    latitude,
    longitude,
    speed_kmh,
    event_timestamp AS last_seen_utc,
    mins_since_last_signal,
    CASE
        WHEN mins_since_last_signal > 30 THEN 'No recent signal'
        WHEN speed_kmh < 15 THEN 'Delayed'
        ELSE 'On route'
    END AS current_status
FROM ranked_events
WHERE rn = 1
ORDER BY vehicle_id
""")

display(spark.table("workspace.gold.live_fleet_status"))

# COMMAND ----------

