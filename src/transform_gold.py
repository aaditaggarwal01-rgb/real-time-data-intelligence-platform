"""
transform_gold.py — Real-Time Data Intelligence Platform (Track A: Earthquake & Weather Alerts)

Week 5 deliverable for the Saras course project
"Data Pipelines with Databricks and Airflow".

Builds the Gold layer (star schema, sql/star_schema.sql) from the Silver
3NF tables (sql/create_tables.sql) using PySpark, and writes the result
as Delta Lake tables in Unity Catalog:

    dim_time, dim_location, dim_magnitude_band, dim_weather_condition,
    fact_earthquake_events   (one row per earthquake event)

Transform rules:
- dim_time is derived from earthquake_events.occurred_at; time_id is the
  event hour as 'YYYY-MM-DDTHH' (e.g. '2026-11-28T14').
- dim_location comes from Silver `places`; `region` is taken from the
  text after the final comma of the USGS place string where present
  (e.g. 'CA' from '6 km WNW of The Geysers, CA'), otherwise NULL.
- dim_magnitude_band is the fixed banding seeded in sql/star_schema.sql.
  A band matches when min_magnitude <= magnitude < max_magnitude
  (max_magnitude NULL means open-ended).
- dim_weather_condition is seeded with the WMO weather-code descriptions
  from sql/star_schema.sql; any code seen in the data but missing from
  the seed list is added with an 'Unknown (code N)' description so the
  fact table never has an orphan weather key.
- The fact takes, for each event, the most recent weather observation
  (max observed_at) if one exists; events without weather keep NULL
  weather measures. Events with a NULL magnitude cannot be banded, so
  they are excluded from the fact and counted in the DQ report.

Data-quality checks (printed as a PASS/FAIL summary at the end):
1. Row-count reconciliation — fact rows == Silver events with a
   non-NULL magnitude.
2. No orphan fact rows — every fact key resolves in its dimension.
3. No NULL keys in the fact table.

Usage (Databricks workspace, serverless compute):
    python src/transform_gold.py \
        [--catalog workspace] [--silver-schema silver] [--gold-schema gold] \
        [--landing-volume /Volumes/workspace/default/iris_data/project_landing]

The landing-volume argument is used to store the DQ report as JSON
(<landing-volume>/dq_reports/gold_dq_<timestamp>.json). Pass an empty
string to skip writing the report file.
"""

import argparse
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Seed data copied from sql/star_schema.sql so the Gold dimensions match
# the documented model exactly.
MAGNITUDE_BANDS = [
    ("micro", "Micro (< 2.0)", -10.0, 2.0),
    ("minor", "Minor (2.0-3.9)", 2.0, 4.0),
    ("light", "Light (4.0-4.9)", 4.0, 5.0),
    ("moderate", "Moderate (5.0-5.9)", 5.0, 6.0),
    ("strong", "Strong (6.0-6.9)", 6.0, 7.0),
    ("major", "Major (7.0+)", 7.0, None),
]

WEATHER_CONDITIONS = [
    (0, "Clear sky"),
    (1, "Mainly clear"),
    (2, "Partly cloudy"),
    (3, "Overcast"),
    (45, "Fog"),
    (48, "Depositing rime fog"),
    (51, "Light drizzle"),
    (53, "Moderate drizzle"),
    (55, "Dense drizzle"),
    (61, "Slight rain"),
    (63, "Moderate rain"),
    (65, "Heavy rain"),
    (71, "Slight snow"),
    (73, "Moderate snow"),
    (75, "Heavy snow"),
    (80, "Slight rain showers"),
    (81, "Moderate rain showers"),
    (82, "Violent rain showers"),
    (95, "Thunderstorm"),
    (96, "Thunderstorm with slight hail"),
    (99, "Thunderstorm with heavy hail"),
]

OCCURRED_AT_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def build_dim_magnitude_band(spark):
    return spark.createDataFrame(
        MAGNITUDE_BANDS, ["band_id", "band_label", "min_magnitude", "max_magnitude"]
    )


def build_dim_weather_condition(spark, weather_df):
    seed = spark.createDataFrame(WEATHER_CONDITIONS, ["weather_code", "description"])
    seen_codes = weather_df.select("weather_code").where(F.col("weather_code").isNotNull()).distinct()
    extras = seen_codes.join(seed, on="weather_code", how="left_anti").withColumn(
        "description", F.concat(F.lit("Unknown (code "), F.col("weather_code").cast("string"), F.lit(")"))
    )
    return seed.unionByName(extras)


def build_dim_time(events_df):
    ts = F.to_timestamp(F.col("occurred_at"), OCCURRED_AT_FORMAT)
    return (
        events_df.select(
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


def build_dim_location(places_df):
    return places_df.select(
        F.col("place_name"),
        F.col("longitude"),
        F.col("latitude"),
        F.when(
            F.col("place_name").contains(","),
            F.trim(F.element_at(F.split(F.col("place_name"), ","), -1)),
        ).alias("region"),
    )


def latest_weather(weather_df):
    """One weather row per event: the observation with the latest observed_at."""
    window = Window.partitionBy("event_id").orderBy(F.col("observed_at").desc())
    return (
        weather_df.withColumn("rn", F.row_number().over(window))
        .where(F.col("rn") == 1)
        .drop("rn")
    )


def build_fact(events_df, weather_df, bands_df):
    banded = events_df.join(
        bands_df,
        (F.col("magnitude") >= F.col("min_magnitude"))
        & ((F.col("max_magnitude").isNull()) | (F.col("magnitude") < F.col("max_magnitude"))),
        how="inner",
    )
    weather = latest_weather(weather_df).select(
        "event_id",
        F.col("weather_code").alias("weather_condition_code"),
        "temperature_c",
        "wind_speed_kmh",
        "precipitation_probability_pct",
    )
    ts = F.to_timestamp(F.col("occurred_at"), OCCURRED_AT_FORMAT)
    return (
        banded.join(weather, on="event_id", how="left")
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


def run_checks(spark, catalog, silver_schema, gold_schema):
    """Run the Gold data-quality checks; returns a list of (name, passed, detail)."""
    events = spark.table(f"{catalog}.{silver_schema}.earthquake_events")
    fact = spark.table(f"{catalog}.{gold_schema}.fact_earthquake_events")
    dim_time = spark.table(f"{catalog}.{gold_schema}.dim_time")
    dim_location = spark.table(f"{catalog}.{gold_schema}.dim_location")
    dim_band = spark.table(f"{catalog}.{gold_schema}.dim_magnitude_band")
    dim_weather = spark.table(f"{catalog}.{gold_schema}.dim_weather_condition")

    checks = []

    silver_total = events.count()
    silver_eligible = events.where(F.col("magnitude").isNotNull()).count()
    excluded_null_mag = silver_total - silver_eligible
    fact_total = fact.count()
    checks.append(
        (
            "Row-count reconciliation (fact == Silver events with non-NULL magnitude)",
            fact_total == silver_eligible,
            f"Silver events: {silver_total}; excluded (NULL magnitude): {excluded_null_mag}; "
            f"expected fact rows: {silver_eligible}; actual fact rows: {fact_total}",
        )
    )

    orphans = {
        "time_id": fact.join(dim_time, on="time_id", how="left_anti").count(),
        "place_name": fact.join(dim_location, on="place_name", how="left_anti").count(),
        "magnitude_band_id": fact.join(dim_band, fact.magnitude_band_id == dim_band.band_id, how="left_anti").count(),
        "weather_condition_code": fact.where(F.col("weather_condition_code").isNotNull())
        .join(dim_weather, fact.weather_condition_code == dim_weather.weather_code, how="left_anti")
        .count(),
    }
    checks.append(
        (
            "No orphan fact rows (every fact key resolves in its dimension)",
            all(count == 0 for count in orphans.values()),
            "; ".join(f"{key}: {count}" for key, count in orphans.items()),
        )
    )

    null_keys = {
        column: fact.where(F.col(column).isNull()).count()
        for column in ("event_id", "time_id", "place_name", "magnitude_band_id")
    }
    checks.append(
        (
            "No NULL keys in fact_earthquake_events",
            all(count == 0 for count in null_keys.values()),
            "; ".join(f"{key}: {count}" for key, count in null_keys.items()),
        )
    )

    return checks


def print_summary(checks):
    print("\n=== Gold data-quality summary ===")
    all_passed = True
    for name, passed, detail in checks:
        status = "PASS" if passed else "FAIL"
        all_passed = all_passed and passed
        print(f"[{status}] {name}\n       {detail}")
    print(f"Overall: {'PASS' if all_passed else 'FAIL'}")
    return all_passed


def write_dq_report(landing_volume, checks, all_passed):
    if not landing_volume:
        return
    report = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "overall": "PASS" if all_passed else "FAIL",
        "checks": [
            {"name": name, "status": "PASS" if passed else "FAIL", "detail": detail}
            for name, passed, detail in checks
        ],
    }
    report_dir = os.path.join(landing_volume, "dq_reports")
    os.makedirs(report_dir, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    report_path = os.path.join(report_dir, f"gold_dq_{stamp}.json")
    with open(report_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    print(f"DQ report written to {report_path}")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Build the Gold star schema from the Silver 3NF tables.")
    parser.add_argument("--catalog", default="workspace", help="Unity Catalog catalog name.")
    parser.add_argument("--silver-schema", default="silver", help="Schema holding the Silver 3NF Delta tables.")
    parser.add_argument("--gold-schema", default="gold", help="Schema to write the Gold Delta tables into.")
    parser.add_argument(
        "--landing-volume",
        default="/Volumes/workspace/default/iris_data/project_landing",
        help="Landing-zone volume path for the DQ report (empty string skips the report file).",
    )
    args = parser.parse_args(argv)

    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {args.catalog}.{args.gold_schema}")

    events = spark.table(f"{args.catalog}.{args.silver_schema}.earthquake_events")
    places = spark.table(f"{args.catalog}.{args.silver_schema}.places")
    weather = spark.table(f"{args.catalog}.{args.silver_schema}.weather_observations")

    bands = build_dim_magnitude_band(spark)
    dim_weather = build_dim_weather_condition(spark, weather)
    dim_time = build_dim_time(events)
    dim_location = build_dim_location(places)
    fact = build_fact(events, weather, bands)

    tables = {
        "dim_magnitude_band": bands,
        "dim_weather_condition": dim_weather,
        "dim_time": dim_time,
        "dim_location": dim_location,
        "fact_earthquake_events": fact,
    }
    for table_name, df in tables.items():
        target = f"{args.catalog}.{args.gold_schema}.{table_name}"
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target)
        )
        print(f"Wrote {target}: {df.count()} rows")

    checks = run_checks(spark, args.catalog, args.silver_schema, args.gold_schema)
    all_passed = print_summary(checks)
    write_dq_report(args.landing_volume, checks, all_passed)

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
