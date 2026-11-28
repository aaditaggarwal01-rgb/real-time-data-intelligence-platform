# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver: load Bronze into the 3NF model
# MAGIC
# MAGIC Week 5 Medallion pipeline, notebook 2 of 3, for the Saras course
# MAGIC project **Real-Time Data Intelligence Platform** (Track A:
# MAGIC Earthquake & Weather Alerts).
# MAGIC
# MAGIC Parses the raw Bronze payloads (notebook 01) into the normalised
# MAGIC 3NF Silver tables defined in `sql/create_tables.sql`:
# MAGIC
# MAGIC - `places` — one row per distinct USGS place string
# MAGIC - `earthquake_events` — one row per USGS event
# MAGIC - `weather_observations` — one row per weather reading
# MAGIC - `ingestion_runs` — one audit row per run
# MAGIC
# MAGIC The logic mirrors `src/load.py` and is idempotent: re-running the
# MAGIC notebook over the same Bronze data changes nothing. Events are
# MAGIC keyed by `event_id` and, where a batch meets existing rows, the
# MAGIC record with the newest USGS `updated` timestamp wins — the same
# MAGIC upsert rule as `load.py`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze schema")
dbutils.widgets.text("silver_schema", "silver", "Silver schema")
dbutils.widgets.text("feed", "all_hour", "USGS feed (for the audit row)")

CATALOG = dbutils.widgets.get("catalog")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema")
FEED = dbutils.widgets.get("feed")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SILVER_SCHEMA}")
print(f"Silver target: {CATALOG}.{SILVER_SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parse the Bronze payloads into Silver rows

# COMMAND ----------

import json
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.window import Window


def iso_from_epoch_ms(epoch_ms):
    if epoch_ms is None:
        return None
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


bronze_eq = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.bronze_earthquake_events")
features = [json.loads(row.raw_json) for row in bronze_eq.select("raw_json").collect()]

event_rows = []
place_rows = {}
for feature in features:
    props = feature.get("properties") or {}
    coords = (feature.get("geometry") or {}).get("coordinates") or []
    longitude = coords[0] if len(coords) > 0 else None
    latitude = coords[1] if len(coords) > 1 else None
    depth_km = coords[2] if len(coords) > 2 else None
    place_name = props.get("place") or "Unknown"
    place_rows.setdefault(place_name, (place_name, longitude, latitude))
    event_rows.append(
        (
            feature.get("id"),
            place_name,
            iso_from_epoch_ms(props.get("time")),
            iso_from_epoch_ms(props.get("updated")),
            props.get("mag"),
            props.get("magType"),
            depth_km,
            longitude,
            latitude,
            props.get("status"),
            1 if props.get("tsunami") else 0,
            props.get("sig"),
            props.get("type"),
            props.get("url"),
            props.get("net"),
        )
    )

EVENT_COLUMNS = [
    "event_id", "place_name", "occurred_at", "updated_at", "magnitude",
    "magnitude_type", "depth_km", "longitude", "latitude", "status",
    "tsunami", "significance", "event_type", "event_url", "source_network",
]
new_events = spark.createDataFrame(event_rows, EVENT_COLUMNS)
new_places = spark.createDataFrame(list(place_rows.values()), ["place_name", "longitude", "latitude"])

bronze_weather = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.bronze_weather_observations")
fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
weather_rows = []
for row in bronze_weather.collect():
    data = json.loads(row.raw_json)
    current = data.get("current") or {}
    weather_rows.append(
        (
            row.event_id,
            current.get("time"),
            current.get("temperature_2m"),
            current.get("relative_humidity_2m"),
            current.get("wind_speed_10m"),
            current.get("precipitation_probability"),
            current.get("weather_code"),
            data.get("timezone"),
            fetched_at,
        )
    )

WEATHER_COLUMNS = [
    "event_id", "observed_at", "temperature_c", "humidity_pct",
    "wind_speed_kmh", "precipitation_probability_pct", "weather_code",
    "timezone_name", "fetched_at",
]
new_weather = spark.createDataFrame(weather_rows, WEATHER_COLUMNS)
print(f"Parsed {new_events.count()} events, {new_places.count()} places, {new_weather.count()} weather rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Merge into the Silver Delta tables (idempotent)
# MAGIC
# MAGIC Each table is rebuilt as *existing ∪ new*, deduplicated on its
# MAGIC natural key — for events the row with the newest `updated_at`
# MAGIC wins, exactly as in `src/load.py`.

# COMMAND ----------


def upsert(table_name, new_df, key_columns, order_column=None):
    target = f"{CATALOG}.{SILVER_SCHEMA}.{table_name}"
    if spark.catalog.tableExists(target):
        combined = spark.table(target).unionByName(new_df)
    else:
        combined = new_df
    if order_column:
        window = Window.partitionBy(*key_columns).orderBy(F.col(order_column).desc())
        combined = (
            combined.withColumn("rn", F.row_number().over(window))
            .where(F.col("rn") == 1)
            .drop("rn")
        )
    else:
        combined = combined.dropDuplicates(key_columns)
    (
        combined.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )
    print(f"{target}: {combined.count()} rows")
    return combined


places = upsert("places", new_places, ["place_name"])
events = upsert("earthquake_events", new_events, ["event_id"], order_column="updated_at")
weather = upsert("weather_observations", new_weather, ["event_id", "observed_at"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Audit row and quick counts

# COMMAND ----------

run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
run_row = spark.createDataFrame(
    [(run_id, now_iso, now_iso, FEED, new_events.count(), new_weather.count(), "success")],
    ["run_id", "started_at", "finished_at", "source_feed", "events_fetched", "weather_fetched", "status"],
)
upsert("ingestion_runs", run_row, ["run_id"])

for table in ("places", "earthquake_events", "weather_observations", "ingestion_runs"):
    count = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.{table}").count()
    print(f"Silver {table}: {count} rows")

display(events.orderBy(F.col("occurred_at").desc()).limit(10))
