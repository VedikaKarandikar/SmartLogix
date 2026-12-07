# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Weather API Ingestion (Open-Meteo)
# MAGIC - Fetches current weather for major logistics hubs via REST API (with retries + offline fallback).
# MAGIC - Stores raw JSON in `/Volumes/workspace/bronze/landing_weather/`.
# MAGIC - Loads `workspace.bronze.weather` and `workspace.silver.weather`.

# COMMAND ----------

import json
import time
import random
import urllib.request
from datetime import datetime, timezone
from pyspark.sql import functions as F

LANDING_WEATHER_PATH = "/Volumes/workspace/bronze/landing_weather"
HUBS = [
    {"city": "Mumbai",    "lat": 19.0760, "lng": 72.8777},
    {"city": "Pune",      "lat": 18.5204, "lng": 73.8567},
    {"city": "Surat",     "lat": 21.1702, "lng": 72.8311},
    {"city": "Delhi",     "lat": 28.7041, "lng": 77.1025},
    {"city": "Bengaluru", "lat": 12.9716, "lng": 77.5946},
]

def fetch_weather_with_retry(city: str, lat: float, lng: float, retries: int = 2) -> dict:
    url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lng}"
        f"¤t=temperature_2m,precipitation,wind_speed_10m,weather_code"
    )
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(url, timeout=5) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                cur = data.get("current", {})
                return {
                    "city": city,
                    "latitude": lat,
                    "longitude": lng,
                    "temperature_c": float(cur.get("temperature_2m", 0.0)),
                    "precipitation_mm": float(cur.get("precipitation", 0.0)),
                    "wind_speed_kmh": float(cur.get("wind_speed_10m", 0.0)),
                    "weather_code": int(cur.get("weather_code", 0)),
                    "observed_at": cur.get("time", datetime.now(timezone.utc).isoformat()),
                    "source_mode": "open_meteo_api"
                }
        except Exception:
            time.sleep(1)

    # Graceful fallback if workspace blocks outbound internet
    return {
        "city": city,
        "latitude": lat,
        "longitude": lng,
        "temperature_c": round(random.uniform(22.0, 34.0), 1),
        "precipitation_mm": round(random.choice([0.0, 0.0, 2.4, 8.5]), 1),
        "wind_speed_kmh": round(random.uniform(6.0, 24.0), 1),
        "weather_code": random.choice([0, 1, 3, 61]),
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "source_mode": "simulated_fallback"
    }

now = datetime.now(timezone.utc)
records = [fetch_weather_with_retry(h["city"], h["lat"], h["lng"]) for h in HUBS]

file_path = f"{LANDING_WEATHER_PATH}/weather_{now.strftime('%Y%m%d_%H%M%S')}.json"
dbutils.fs.put(file_path, "\n".join(json.dumps(r) for r in records), overwrite=True)
print(f"Wrote {len(records)} weather records ({records[0]['source_mode']}) to {file_path}")

# COMMAND ----------

# Ingest to Bronze (append) and Silver (latest weather per city via MERGE)
raw_df = (
    spark.read.json(file_path)
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.lit(file_path))
)

raw_df.write.format("delta").mode("append").saveAsTable("workspace.bronze.weather")

silver_weather_df = (
    raw_df
    .withColumn("observed_at", F.to_timestamp("observed_at"))
    .withColumn(
        "weather_risk_level",
        F.when((F.col("precipitation_mm") >= 5.0) | (F.col("wind_speed_kmh") >= 30.0), "High")
         .when(F.col("precipitation_mm") > 0.0, "Moderate")
         .otherwise("Low")
    )
    .withColumn("silver_updated_at", F.current_timestamp())
)

target = "workspace.silver.weather"
if not spark.catalog.tableExists(target):
    silver_weather_df.write.format("delta").mode("overwrite").saveAsTable(target)
else:
    silver_weather_df.createOrReplaceTempView("_weather_stg")
    spark.sql(f"""
        MERGE INTO {target} AS t
        USING _weather_stg AS s
        ON t.city = s.city
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

display(spark.table(target))

# COMMAND ----------

