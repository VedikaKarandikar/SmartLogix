# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Simulated Vehicle GPS Event Generator
# MAGIC Generates JSON batches into `/Volumes/workspace/bronze/landing_gps/` to simulate live fleet telemetry.

# COMMAND ----------

import json
import random
from datetime import datetime, timedelta, timezone

LANDING_GPS_PATH = "/Volumes/workspace/bronze/landing_gps"

FLEET = [
    {"vehicle_id": "VH-101", "route": "Mumbai -> Pune",    "lat": 19.0760, "lng": 72.8777, "shipment_id": "SHP-9001"},
    {"vehicle_id": "VH-102", "route": "Surat -> Ahmedabad","lat": 21.1702, "lng": 72.8311, "shipment_id": "SHP-9002"},
    {"vehicle_id": "VH-103", "route": "Pune -> Nashik",    "lat": 18.5204, "lng": 73.8567, "shipment_id": "SHP-9003"},
    {"vehicle_id": "VH-104", "route": "Delhi -> Jaipur",   "lat": 28.7041, "lng": 77.1025, "shipment_id": "SHP-9004"},
    {"vehicle_id": "VH-105", "route": "Bengaluru -> Mysuru","lat": 12.9716,"lng": 77.5946, "shipment_id": "SHP-9005"},
]

now = datetime.now(timezone.utc)
events = []

for v in FLEET:
    # Simulate VH-103 having a stale signal (45 mins old) so fleet monitor flags "No recent signal"
    offset_mins = 45 if v["vehicle_id"] == "VH-103" else random.randint(0, 3)
    # Simulate VH-102 moving very slowly (delayed)
    speed = round(random.uniform(5.0, 12.0), 1) if v["vehicle_id"] == "VH-102" else round(random.uniform(45.0, 75.0), 1)

    event = {
        "event_id": f"EVT-{v['vehicle_id']}-{int(now.timestamp())}",
        "vehicle_id": v["vehicle_id"],
        "shipment_id": v["shipment_id"],
        "route": v["route"],
        "latitude": round(v["lat"] + random.uniform(-0.05, 0.05), 6),
        "longitude": round(v["lng"] + random.uniform(-0.05, 0.05), 6),
        "speed_kmh": speed,
        "event_timestamp": (now - timedelta(minutes=offset_mins)).isoformat()
    }
    events.append(event)

# Inject 1 exact duplicate event (tests streaming deduplication)
events.append(events[0].copy())

# Inject 1 schema-evolution event with a new field (tests Auto Loader addNewColumns)
evolved_event = events[1].copy()
evolved_event["event_id"] = f"EVT-VH-102-EVOLVED-{int(now.timestamp())}"
evolved_event["battery_pct"] = 84
events.append(evolved_event)

# Write as newline-delimited JSON (NDJSON)
batch_filename = f"gps_batch_{now.strftime('%Y%m%d_%H%M%S')}.json"
full_path = f"{LANDING_GPS_PATH}/{batch_filename}"
ndjson_payload = "\n".join(json.dumps(e) for e in events)

dbutils.fs.put(full_path, ndjson_payload, overwrite=True)
print(f"Wrote {len(events)} GPS events to {full_path}")

# COMMAND ----------

