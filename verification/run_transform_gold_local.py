"""
run_transform_gold_local.py — run the real src/transform_gold.py locally

Verification harness (not part of the course deliverable). It:

1. Exports the Silver tables from verification/silver.db (built by
   src/load.py) to JSON-lines files with faithful types.
2. Starts a local Spark session with the Delta Lake catalog configured
   as `spark_catalog`, and writes the Silver tables as Delta tables in
   the `silver` schema.
3. Calls src/transform_gold.py's main() unchanged, with
   --catalog spark_catalog (the local stand-in for the Databricks
   `workspace` Unity Catalog), --silver-schema silver,
   --gold-schema gold and a local folder as the landing volume for the
   DQ report.
4. Reads the Gold Delta tables back and runs the dashboard analytical
   queries against them.

Usage:
    python verification/run_transform_gold_local.py
"""

import json
import os
import sqlite3
import sys

BASE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(BASE)
sys.path.insert(0, os.path.join(REPO, "src"))

SILVER_DB = os.path.join(BASE, "silver.db")
EXPORT_DIR = os.path.join(BASE, "silver_export")
DQ_DIR = os.path.join(BASE, "dq_out")

TABLES = ("places", "earthquake_events", "weather_observations")


def export_silver():
    os.makedirs(EXPORT_DIR, exist_ok=True)
    conn = sqlite3.connect(SILVER_DB)
    conn.row_factory = sqlite3.Row
    paths = {}
    for table in TABLES:
        rows = [dict(row) for row in conn.execute(f"SELECT * FROM {table}")]
        path = os.path.join(EXPORT_DIR, f"{table}.json")
        with open(path, "w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row) + "\n")
        paths[table] = path
        print(f"Exported {table}: {len(rows)} rows -> {path}")
    return paths


def main():
    paths = export_silver()

    from pyspark.sql import SparkSession
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    # Delta Lake is configured from JARs downloaded from Maven Central
    # into verification/jars/ (delta-spark, delta-storage, delta-kernel
    # api/defaults, antlr4-runtime). The usual
    # delta.configure_spark_with_delta_pip route resolves the JARs with
    # Ivy at session start, which fails behind this machine's egress
    # proxy (java.util.NoSuchElementException from Ivy), so the JARs are
    # passed directly instead.
    jar_dir = os.path.join(BASE, "jars")
    jars = ",".join(
        os.path.join(jar_dir, name)
        for name in sorted(os.listdir(jar_dir))
        if name.endswith(".jar")
    )
    builder = (
        SparkSession.builder.appName("week5-transform-gold-local")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.warehouse.dir", os.path.join(BASE, "spark-warehouse"))
        .config("spark.local.dir", os.path.join(BASE, "spark-tmp"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars", jars)
        # Force all Spark networking onto the loopback interface: this
        # sandbox intercepts non-local TCP, which otherwise corrupts the
        # driver's RPC frames ("Too large frame" errors).
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    schemas = {
        "places": StructType([
            StructField("place_name", StringType()),
            StructField("longitude", DoubleType()),
            StructField("latitude", DoubleType()),
        ]),
        "earthquake_events": StructType([
            StructField("event_id", StringType()),
            StructField("place_name", StringType()),
            StructField("occurred_at", StringType()),
            StructField("updated_at", StringType()),
            StructField("magnitude", DoubleType()),
            StructField("magnitude_type", StringType()),
            StructField("depth_km", DoubleType()),
            StructField("longitude", DoubleType()),
            StructField("latitude", DoubleType()),
            StructField("status", StringType()),
            StructField("tsunami", IntegerType()),
            StructField("significance", IntegerType()),
            StructField("event_type", StringType()),
            StructField("event_url", StringType()),
            StructField("source_network", StringType()),
        ]),
        "weather_observations": StructType([
            StructField("event_id", StringType()),
            StructField("observed_at", StringType()),
            StructField("temperature_c", DoubleType()),
            StructField("humidity_pct", DoubleType()),
            StructField("wind_speed_kmh", DoubleType()),
            StructField("precipitation_probability_pct", DoubleType()),
            StructField("weather_code", IntegerType()),
            StructField("timezone_name", StringType()),
            StructField("fetched_at", StringType()),
        ]),
    }

    spark.sql("CREATE SCHEMA IF NOT EXISTS spark_catalog.silver")
    for table in TABLES:
        df = spark.read.schema(schemas[table]).json(paths[table])
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(f"spark_catalog.silver.{table}")
        )
        print(f"Wrote spark_catalog.silver.{table}: {df.count()} rows")

    print("\n=== Running src/transform_gold.py (unchanged) ===")
    import transform_gold

    exit_code = transform_gold.main([
        "--catalog", "spark_catalog",
        "--silver-schema", "silver",
        "--gold-schema", "gold",
        "--landing-volume", DQ_DIR,
    ])
    print(f"transform_gold.py exit code: {exit_code}")

    print("\n=== Gold Delta table counts (read back) ===")
    for table in ("dim_time", "dim_location", "dim_magnitude_band", "dim_weather_condition", "fact_earthquake_events"):
        count = spark.table(f"spark_catalog.gold.{table}").count()
        print(f"spark_catalog.gold.{table}: {count} rows")

    print("\n=== Analytical queries against the Gold Delta tables ===")
    queries = {
        "Events by magnitude band": """
            SELECT b.band_label AS magnitude_band, COUNT(*) AS events
            FROM spark_catalog.gold.fact_earthquake_events f
            JOIN spark_catalog.gold.dim_magnitude_band b ON f.magnitude_band_id = b.band_id
            GROUP BY b.band_label, b.min_magnitude ORDER BY b.min_magnitude
        """,
        "Events by weather condition": """
            SELECT COALESCE(w.description, 'No weather data') AS weather_condition, COUNT(*) AS events
            FROM spark_catalog.gold.fact_earthquake_events f
            LEFT JOIN spark_catalog.gold.dim_weather_condition w ON f.weather_condition_code = w.weather_code
            GROUP BY COALESCE(w.description, 'No weather data') ORDER BY events DESC
        """,
        "Events over time (hourly)": """
            SELECT t.event_date, t.event_hour, COUNT(*) AS events
            FROM spark_catalog.gold.fact_earthquake_events f
            JOIN spark_catalog.gold.dim_time t ON f.time_id = t.time_id
            GROUP BY t.event_date, t.event_hour ORDER BY t.event_date, t.event_hour
        """,
        "Top locations by event count": """
            SELECT f.place_name, l.region, COUNT(*) AS events,
                   MAX(f.magnitude) AS max_magnitude, ROUND(AVG(f.magnitude), 2) AS avg_magnitude
            FROM spark_catalog.gold.fact_earthquake_events f
            JOIN spark_catalog.gold.dim_location l ON f.place_name = l.place_name
            GROUP BY f.place_name, l.region ORDER BY events DESC, max_magnitude DESC LIMIT 10
        """,
    }
    for title, sql in queries.items():
        print(f"\n-- {title} --")
        spark.sql(sql).show(truncate=False)

    spark.stop()
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
