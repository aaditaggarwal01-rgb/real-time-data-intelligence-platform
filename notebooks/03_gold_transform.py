# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold: build the star schema from Silver
# MAGIC
# MAGIC Week 5 Medallion pipeline, notebook 3 of 3, for the Saras course
# MAGIC project **Real-Time Data Intelligence Platform** (Track A:
# MAGIC Earthquake & Weather Alerts).
# MAGIC
# MAGIC Builds the Gold star schema (`sql/star_schema.sql`) from the
# MAGIC Silver 3NF Delta tables (notebook 02) and writes Delta Lake
# MAGIC tables:
# MAGIC
# MAGIC - `dim_time` — one row per event hour
# MAGIC - `dim_location` — one row per place
# MAGIC - `dim_magnitude_band` — the fixed USGS-style banding
# MAGIC - `dim_weather_condition` — WMO weather-code descriptions
# MAGIC - `fact_earthquake_events` — one row per event, with the most
# MAGIC   recent weather observation attached
# MAGIC
# MAGIC This is the notebook form of `src/transform_gold.py` — the same
# MAGIC transform rules and the same data-quality checks:
# MAGIC row-count reconciliation, no orphan fact rows, no NULL keys.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("silver_schema", "silver", "Silver schema")
dbutils.widgets.text("gold_schema", "gold", "Gold schema")

CATALOG = dbutils.widgets.get("catalog")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{GOLD_SCHEMA}")
print(f"Gold target: {CATALOG}.{GOLD_SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Seed dimensions (fixed banding and WMO weather codes)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

MAGNITUDE_BANDS = [
    ("micro", "Micro (< 2.0)", -10.0, 2.0),
    ("minor", "Minor (2.0-3.9)", 2.0, 4.0),
    ("light", "Light (4.0-4.9)", 4.0, 5.0),
    ("moderate", "Moderate (5.0-5.9)", 5.0, 6.0),
    ("strong", "Strong (6.0-6.9)", 6.0, 7.0),
    ("major", "Major (7.0+)", 7.0, None),
]
WEATHER_CONDITIONS = [
    (0, "Clear sky"), (1, "Mainly clear"), (2, "Partly cloudy"), (3, "Overcast"),
    (45, "Fog"), (48, "Depositing rime fog"),
    (51, "Light drizzle"), (53, "Moderate drizzle"), (55, "Dense drizzle"),
    (61, "Slight rain"), (63, "Moderate rain"), (65, "Heavy rain"),
    (71, "Slight snow"), (73, "Moderate snow"), (75, "Heavy snow"),
    (80, "Slight rain showers"), (81, "Moderate rain showers"), (82, "Violent rain showers"),
    (95, "Thunderstorm"), (96, "Thunderstorm with slight hail"), (99, "Thunderstorm with heavy hail"),
]

dim_band = spark.createDataFrame(
    MAGNITUDE_BANDS, ["band_id", "band_label", "min_magnitude", "max_magnitude"]
)

events = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.earthquake_events")
places = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.places")
weather = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.weather_observations")

# Seed descriptions, plus any code seen in the data that the seed list
# does not cover, so the fact can never point at a missing dimension row.
dim_weather_seed = spark.createDataFrame(WEATHER_CONDITIONS, ["weather_code", "description"])
extra_codes = (
    weather.select("weather_code")
    .where(F.col("weather_code").isNotNull())
    .distinct()
    .join(dim_weather_seed, on="weather_code", how="left_anti")
    .withColumn("description", F.concat(F.lit("Unknown (code "), F.col("weather_code").cast("string"), F.lit(")")))
)
dim_weather = dim_weather_seed.unionByName(extra_codes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build dim_time and dim_location from Silver

# COMMAND ----------

OCCURRED_AT_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
ts = F.to_timestamp(F.col("occurred_at"), OCCURRED_AT_FORMAT)

dim_time = (
    events.select(
        F.date_format(ts, "yyyy-MM-dd'T'HH").alias("time_id"),
        F.date_format(ts, "yyyy-MM-dd").alias("event_date"),
        F.hour(ts).alias("event_hour"),
        F.date_format(ts, "EEEE").alias("day_of_week"),
        F.month(ts).alias("month"),
        F.year(ts).alias("year"),
    )
    .where(F.col("time_id").isNotNull())
    .distinct()
)

dim_location = places.select(
    F.col("place_name"),
    F.col("longitude"),
    F.col("latitude"),
    F.when(
        F.col("place_name").contains(","),
        F.trim(F.element_at(F.split(F.col("place_name"), ","), -1)),
    ).alias("region"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the fact table
# MAGIC
# MAGIC Each event is banded by magnitude and joined to its most recent
# MAGIC weather observation. Events with a NULL magnitude cannot be
# MAGIC banded, so they are excluded here and counted by the checks
# MAGIC below; events without weather keep NULL weather measures.

# COMMAND ----------

banded = events.join(
    dim_band,
    (F.col("magnitude") >= F.col("min_magnitude"))
    & ((F.col("max_magnitude").isNull()) | (F.col("magnitude") < F.col("max_magnitude"))),
    how="inner",
)

weather_window = Window.partitionBy("event_id").orderBy(F.col("observed_at").desc())
latest_weather = (
    weather.withColumn("rn", F.row_number().over(weather_window))
    .where(F.col("rn") == 1)
    .select(
        "event_id",
        F.col("weather_code").alias("weather_condition_code"),
        "temperature_c",
        "wind_speed_kmh",
        "precipitation_probability_pct",
    )
)

fact = (
    banded.join(latest_weather, on="event_id", how="left")
    .select(
        F.col("event_id"),
        F.date_format(ts, "yyyy-MM-dd'T'HH").alias("time_id"),
        F.col("place_name"),
        F.col("band_id").alias("magnitude_band_id"),
        F.col("weather_condition_code"),
        F.col("magnitude"),
        F.col("depth_km"),
        F.col("temperature_c"),
        F.col("wind_speed_kmh"),
        F.col("precipitation_probability_pct"),
        F.col("tsunami"),
        F.col("significance"),
    )
    .distinct()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the Gold Delta tables

# COMMAND ----------

for table_name, df in {
    "dim_magnitude_band": dim_band,
    "dim_weather_condition": dim_weather,
    "dim_time": dim_time,
    "dim_location": dim_location,
    "fact_earthquake_events": fact,
}.items():
    target = f"{CATALOG}.{GOLD_SCHEMA}.{table_name}"
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )
    print(f"Wrote {target}: {df.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data-quality checks

# COMMAND ----------

fact_t = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.fact_earthquake_events")
silver_total = events.count()
silver_eligible = events.where(F.col("magnitude").isNotNull()).count()
fact_total = fact_t.count()

orphan_time = fact_t.join(spark.table(f"{CATALOG}.{GOLD_SCHEMA}.dim_time"), on="time_id", how="left_anti").count()
orphan_place = fact_t.join(spark.table(f"{CATALOG}.{GOLD_SCHEMA}.dim_location"), on="place_name", how="left_anti").count()
band_dim = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.dim_magnitude_band")
orphan_band = fact_t.join(
    band_dim,
    fact_t.magnitude_band_id == band_dim.band_id,
    how="left_anti",
).count()
null_keys = sum(
    fact_t.where(F.col(column).isNull()).count()
    for column in ("event_id", "time_id", "place_name", "magnitude_band_id")
)

checks = [
    ("Row-count reconciliation", fact_total == silver_eligible,
     f"Silver events: {silver_total}; excluded (NULL magnitude): {silver_total - silver_eligible}; fact rows: {fact_total}"),
    ("No orphan fact rows", orphan_time == 0 and orphan_place == 0 and orphan_band == 0,
     f"time orphans: {orphan_time}; place orphans: {orphan_place}; band orphans: {orphan_band}"),
    ("No NULL keys", null_keys == 0, f"NULL key values across fact key columns: {null_keys}"),
]
print("=== Gold data-quality summary ===")
for name, passed, detail in checks:
    print(f"[{'PASS' if passed else 'FAIL'}] {name} — {detail}")
print("Overall:", "PASS" if all(passed for _, passed, _ in checks) else "FAIL")

# COMMAND ----------

# MAGIC %md
# MAGIC ## A first look at the Gold data

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT b.band_label, COUNT(*) AS events
        FROM {CATALOG}.{GOLD_SCHEMA}.fact_earthquake_events f
        JOIN {CATALOG}.{GOLD_SCHEMA}.dim_magnitude_band b
          ON f.magnitude_band_id = b.band_id
        GROUP BY b.band_label, b.min_magnitude
        ORDER BY b.min_magnitude
        """
    )
)

display(
    spark.sql(
        f"""
        SELECT t.event_date, t.event_hour, COUNT(*) AS events
        FROM {CATALOG}.{GOLD_SCHEMA}.fact_earthquake_events f
        JOIN {CATALOG}.{GOLD_SCHEMA}.dim_time t ON f.time_id = t.time_id
        GROUP BY t.event_date, t.event_hour
        ORDER BY t.event_date, t.event_hour
        """
    )
)
