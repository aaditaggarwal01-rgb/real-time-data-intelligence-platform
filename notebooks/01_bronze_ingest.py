# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze: ingest USGS earthquakes + Open-Meteo weather
# MAGIC
# MAGIC Week 5 Medallion pipeline, notebook 1 of 3, for the Saras course
# MAGIC project **Real-Time Data Intelligence Platform** (Track A:
# MAGIC Earthquake & Weather Alerts).
# MAGIC
# MAGIC What this notebook does:
# MAGIC 1. Fetches the USGS earthquake feed and the current Open-Meteo
# MAGIC    weather at each event location (same logic as `src/ingest.py`,
# MAGIC    with retries and exponential backoff; both APIs are free and
# MAGIC    keyless).
# MAGIC 2. Lands the raw JSON responses **unchanged** in the Unity Catalog
# MAGIC    landing volume — these files are the Bronze source of record.
# MAGIC 3. Writes two raw Delta tables in the Bronze schema, one row per
# MAGIC    API object with the payload kept as a raw JSON string, so the
# MAGIC    Silver notebook can be re-run from Bronze at any time.
# MAGIC
# MAGIC Runs on serverless compute in Databricks Free Edition: no DBFS,
# MAGIC no classic clusters, all storage in Unity Catalog.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze schema")
dbutils.widgets.text("landing_volume", "/Volumes/workspace/default/iris_data/project_landing", "Landing volume")
dbutils.widgets.text("feed", "all_hour", "USGS feed")
dbutils.widgets.text("max_events", "20", "Max events to enrich with weather")

CATALOG = dbutils.widgets.get("catalog")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema")
LANDING_VOLUME = dbutils.widgets.get("landing_volume")
FEED = dbutils.widgets.get("feed")
MAX_EVENTS = int(dbutils.widgets.get("max_events"))

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{BRONZE_SCHEMA}")
print(f"Bronze target: {CATALOG}.{BRONZE_SCHEMA}; landing volume: {LANDING_VOLUME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fetch from the APIs (retries with exponential backoff)

# COMMAND ----------

import json
import os
import time
from datetime import datetime, timezone

import requests

USGS_FEEDS = {
    "all_hour": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson",
    "all_day": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson",
    "all_week": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_week.geojson",
    "all_month": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_month.geojson",
}
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
MAX_ATTEMPTS = 4
BACKOFF_BASE_SECONDS = 1.0


def fetch_json(url, params=None):
    """GET a JSON document, retrying with exponential backoff (as in src/ingest.py)."""
    last_error = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.get(url, params=params, timeout=30)
        except requests.RequestException as exc:
            last_error = exc
            print(f"Attempt {attempt}/{MAX_ATTEMPTS} failed for {url}: {exc}")
        else:
            if response.status_code == 200:
                return response.json()
            if 400 <= response.status_code < 500:
                response.raise_for_status()
            print(f"Attempt {attempt}/{MAX_ATTEMPTS}: HTTP {response.status_code} from {url}")
        if attempt < MAX_ATTEMPTS:
            time.sleep(BACKOFF_BASE_SECONDS * (2 ** (attempt - 1)))
    if last_error is not None:
        raise last_error
    raise RuntimeError(f"Failed to fetch {url} after {MAX_ATTEMPTS} attempts")


def fetch_weather(latitude, longitude):
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation_probability,weather_code",
        "timezone": "auto",
    }
    return fetch_json(OPEN_METEO_URL, params=params)


def save_json(payload, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)
    print(f"Saved {path}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the ingestion and land the raw files

# COMMAND ----------

run_stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

earthquakes = fetch_json(USGS_FEEDS[FEED])
features = earthquakes.get("features", [])
print(f"Fetched {len(features)} earthquake events from USGS feed '{FEED}'")

eq_path = os.path.join(LANDING_VOLUME, "usgs", run_date, f"earthquakes_{FEED}_{run_stamp}.geojson")
save_json(earthquakes, eq_path)

weather_payloads = {}  # event_id -> raw Open-Meteo response
for feature in features[:MAX_EVENTS]:
    coords = (feature.get("geometry") or {}).get("coordinates") or []
    if len(coords) < 2:
        continue
    event_id = feature.get("id", "unknown")
    try:
        weather = fetch_weather(coords[1], coords[0])
    except Exception as exc:  # keep the run going if one lookup fails
        print(f"Weather lookup failed for {event_id}: {exc}")
        continue
    weather_path = os.path.join(LANDING_VOLUME, "open_meteo", run_date, f"weather_{event_id}_{run_stamp}.json")
    save_json(weather, weather_path)
    weather_payloads[event_id] = weather

manifest = {
    "run": run_stamp,
    "feed": FEED,
    "earthquake_file": eq_path,
    "earthquake_count": len(features),
    "weather_count": len(weather_payloads),
}
save_json(manifest, os.path.join(LANDING_VOLUME, "_manifests", f"run_{run_stamp}.json"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the raw Bronze Delta tables (payload kept as raw JSON)

# COMMAND ----------

from pyspark.sql import Row

eq_rows = [
    Row(event_id=feature.get("id"), raw_json=json.dumps(feature), feed=FEED, ingested_at=ingested_at)
    for feature in features
]
eq_df = spark.createDataFrame(eq_rows)
(
    eq_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{BRONZE_SCHEMA}.bronze_earthquake_events")
)

weather_rows = [
    Row(event_id=event_id, raw_json=json.dumps(payload), ingested_at=ingested_at)
    for event_id, payload in weather_payloads.items()
]
weather_df = spark.createDataFrame(weather_rows)
(
    weather_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{BRONZE_SCHEMA}.bronze_weather_observations")
)

print(f"Bronze earthquakes: {eq_df.count()} rows; Bronze weather: {weather_df.count()} rows")
display(eq_df.limit(5))
