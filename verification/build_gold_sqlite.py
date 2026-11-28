"""
build_gold_sqlite.py — local SQLite equivalent of src/transform_gold.py

Applies exactly the same transform rules and data-quality checks as the
PySpark script, but against the local SQLite Silver database produced by
src/load.py, so the Week 5 Gold build can be verified without a
Databricks workspace:

- dim_time: one row per event hour; time_id = 'YYYY-MM-DDTHH' taken from
  earthquake_events.occurred_at; day_of_week is the full English day name
  (the PySpark version uses date_format(..., 'EEEE')).
- dim_location: from Silver `places`; region = text after the final
  comma of the place string, trimmed, where a comma is present, else
  NULL (same rule as the PySpark element_at(split(...), -1)).
- dim_magnitude_band / dim_weather_condition: seeded by
  sql/star_schema.sql; weather codes seen in the data but missing from
  the seed are added as 'Unknown (code N)'.
- fact_earthquake_events: one row per event with a non-NULL magnitude
  (band match: min_magnitude <= magnitude < max_magnitude, NULL max is
  open-ended), enriched with the most recent weather observation for the
  event (max observed_at); events without weather keep NULL measures.
  Events with a NULL magnitude are excluded and counted.

Data-quality checks (identical to src/transform_gold.py):
1. Row-count reconciliation — fact rows == Silver events with a
   non-NULL magnitude.
2. No orphan fact rows — every fact key resolves in its dimension.
3. No NULL keys in the fact table.

Usage:
    python verification/build_gold_sqlite.py \
        [--silver verification/silver.db] [--gold verification/gold.db] \
        [--results verification/gold_results.json]
"""

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime

DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def build_gold(silver_path, gold_path):
    silver = sqlite3.connect(silver_path)
    silver.row_factory = sqlite3.Row

    if os.path.exists(gold_path):
        os.remove(gold_path)
    gold = sqlite3.connect(gold_path)
    gold.row_factory = sqlite3.Row
    gold.execute("PRAGMA foreign_keys = ON")
    ddl_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sql", "star_schema.sql")
    with open(ddl_path, encoding="utf-8") as fh:
        gold.executescript(fh.read())

    events = silver.execute("SELECT * FROM earthquake_events").fetchall()
    places = silver.execute("SELECT * FROM places").fetchall()
    weather = silver.execute("SELECT * FROM weather_observations").fetchall()

    # dim_time — one row per distinct event hour.
    seen_hours = {}
    for ev in events:
        occurred = ev["occurred_at"]
        if not occurred:
            continue
        time_id = occurred[:13]  # 'YYYY-MM-DDTHH'
        if time_id in seen_hours:
            continue
        moment = datetime.strptime(occurred, "%Y-%m-%dT%H:%M:%SZ")
        seen_hours[time_id] = (
            time_id,
            occurred[:10],
            moment.hour,
            DAY_NAMES[moment.weekday()],
            moment.month,
            moment.year,
        )
    gold.executemany(
        "INSERT INTO dim_time (time_id, event_date, event_hour, day_of_week, month, year) VALUES (?, ?, ?, ?, ?, ?)",
        seen_hours.values(),
    )

    # dim_location — region = text after the final comma, trimmed.
    for place in places:
        name = place["place_name"]
        region = name.rsplit(",", 1)[-1].strip() if "," in name else None
        gold.execute(
            "INSERT INTO dim_location (place_name, longitude, latitude, region) VALUES (?, ?, ?, ?)",
            (name, place["longitude"], place["latitude"], region),
        )

    # dim_weather_condition — add any code seen in the data but not seeded.
    seeded = {row[0] for row in gold.execute("SELECT weather_code FROM dim_weather_condition")}
    for code in sorted({w["weather_code"] for w in weather if w["weather_code"] is not None} - seeded):
        gold.execute(
            "INSERT INTO dim_weather_condition (weather_code, description) VALUES (?, ?)",
            (code, f"Unknown (code {code})"),
        )

    bands = gold.execute("SELECT band_id, min_magnitude, max_magnitude FROM dim_magnitude_band").fetchall()

    # Latest weather observation per event (max observed_at).
    latest_weather = {}
    for w in weather:
        current = latest_weather.get(w["event_id"])
        if current is None or w["observed_at"] > current["observed_at"]:
            latest_weather[w["event_id"]] = w

    fact_rows = 0
    excluded_null_mag = 0
    for ev in events:
        magnitude = ev["magnitude"]
        if magnitude is None:
            excluded_null_mag += 1
            continue
        band_id = None
        for band in bands:
            if magnitude >= band["min_magnitude"] and (band["max_magnitude"] is None or magnitude < band["max_magnitude"]):
                band_id = band["band_id"]
                break
        w = latest_weather.get(ev["event_id"])
        gold.execute(
            """
            INSERT INTO fact_earthquake_events (
                event_id, time_id, place_name, magnitude_band_id,
                weather_condition_code, magnitude, depth_km, temperature_c,
                wind_speed_kmh, precipitation_probability_pct, tsunami, significance
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ev["event_id"],
                ev["occurred_at"][:13],
                ev["place_name"],
                band_id,
                w["weather_code"] if w else None,
                magnitude,
                ev["depth_km"],
                w["temperature_c"] if w else None,
                w["wind_speed_kmh"] if w else None,
                w["precipitation_probability_pct"] if w else None,
                ev["tsunami"],
                ev["significance"],
            ),
        )
        fact_rows += 1

    gold.commit()
    return gold, {
        "silver_events": len(events),
        "excluded_null_magnitude": excluded_null_mag,
        "fact_rows_inserted": fact_rows,
    }


def run_checks(silver_path, gold):
    silver = sqlite3.connect(silver_path)
    checks = []

    silver_total = silver.execute("SELECT COUNT(*) FROM earthquake_events").fetchone()[0]
    silver_eligible = silver.execute(
        "SELECT COUNT(*) FROM earthquake_events WHERE magnitude IS NOT NULL"
    ).fetchone()[0]
    fact_total = gold.execute("SELECT COUNT(*) FROM fact_earthquake_events").fetchone()[0]
    checks.append((
        "Row-count reconciliation (fact == Silver events with non-NULL magnitude)",
        fact_total == silver_eligible,
        f"Silver events: {silver_total}; excluded (NULL magnitude): {silver_total - silver_eligible}; "
        f"expected fact rows: {silver_eligible}; actual fact rows: {fact_total}",
    ))

    orphans = {
        "time_id": gold.execute(
            "SELECT COUNT(*) FROM fact_earthquake_events f LEFT JOIN dim_time d ON f.time_id = d.time_id "
            "WHERE d.time_id IS NULL"
        ).fetchone()[0],
        "place_name": gold.execute(
            "SELECT COUNT(*) FROM fact_earthquake_events f LEFT JOIN dim_location d ON f.place_name = d.place_name "
            "WHERE d.place_name IS NULL"
        ).fetchone()[0],
        "magnitude_band_id": gold.execute(
            "SELECT COUNT(*) FROM fact_earthquake_events f LEFT JOIN dim_magnitude_band d "
            "ON f.magnitude_band_id = d.band_id WHERE d.band_id IS NULL"
        ).fetchone()[0],
        "weather_condition_code": gold.execute(
            "SELECT COUNT(*) FROM fact_earthquake_events f LEFT JOIN dim_weather_condition d "
            "ON f.weather_condition_code = d.weather_code "
            "WHERE f.weather_condition_code IS NOT NULL AND d.weather_code IS NULL"
        ).fetchone()[0],
    }
    checks.append((
        "No orphan fact rows (every fact key resolves in its dimension)",
        all(count == 0 for count in orphans.values()),
        "; ".join(f"{key}: {count}" for key, count in orphans.items()),
    ))

    null_keys = {
        column: gold.execute(
            f"SELECT COUNT(*) FROM fact_earthquake_events WHERE {column} IS NULL"
        ).fetchone()[0]
        for column in ("event_id", "time_id", "place_name", "magnitude_band_id")
    }
    checks.append((
        "No NULL keys in fact_earthquake_events",
        all(count == 0 for count in null_keys.values()),
        "; ".join(f"{key}: {count}" for key, count in null_keys.items()),
    ))

    return checks


def analytical_queries(gold):
    queries = {
        "Events by magnitude band": """
            SELECT b.band_label AS magnitude_band, COUNT(*) AS events
            FROM fact_earthquake_events f
            JOIN dim_magnitude_band b ON f.magnitude_band_id = b.band_id
            GROUP BY b.band_label, b.min_magnitude
            ORDER BY b.min_magnitude
        """,
        "Events by weather condition": """
            SELECT COALESCE(w.description, 'No weather data') AS weather_condition, COUNT(*) AS events
            FROM fact_earthquake_events f
            LEFT JOIN dim_weather_condition w ON f.weather_condition_code = w.weather_code
            GROUP BY COALESCE(w.description, 'No weather data')
            ORDER BY events DESC
        """,
        "Events over time (hourly)": """
            SELECT t.event_date, t.event_hour, COUNT(*) AS events
            FROM fact_earthquake_events f
            JOIN dim_time t ON f.time_id = t.time_id
            GROUP BY t.event_date, t.event_hour
            ORDER BY t.event_date, t.event_hour
        """,
        "Top locations by event count": """
            SELECT f.place_name, l.region, COUNT(*) AS events,
                   MAX(f.magnitude) AS max_magnitude, ROUND(AVG(f.magnitude), 2) AS avg_magnitude
            FROM fact_earthquake_events f
            JOIN dim_location l ON f.place_name = l.place_name
            GROUP BY f.place_name, l.region
            ORDER BY events DESC, max_magnitude DESC
            LIMIT 10
        """,
        "Headline counters": """
            SELECT COUNT(*) AS total_events, ROUND(MAX(magnitude), 1) AS strongest_magnitude,
                   SUM(tsunami) AS tsunami_flagged_events,
                   COUNT(weather_condition_code) AS events_with_weather
            FROM fact_earthquake_events
        """,
        "Latest events": """
            SELECT f.event_id, t.event_date, t.event_hour, f.place_name, b.band_label AS magnitude_band,
                   f.magnitude, f.depth_km, w.description AS weather_condition,
                   f.temperature_c, f.wind_speed_kmh, f.precipitation_probability_pct,
                   f.tsunami, f.significance
            FROM fact_earthquake_events f
            JOIN dim_time t ON f.time_id = t.time_id
            JOIN dim_magnitude_band b ON f.magnitude_band_id = b.band_id
            LEFT JOIN dim_weather_condition w ON f.weather_condition_code = w.weather_code
            ORDER BY t.event_date DESC, t.event_hour DESC, f.magnitude DESC
            LIMIT 25
        """,
    }
    results = {}
    for title, sql in queries.items():
        cursor = gold.execute(sql)
        columns = [d[0] for d in cursor.description]
        rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
        results[title] = {"columns": columns, "rows": rows}
    return results


def main(argv=None):
    parser = argparse.ArgumentParser(description="Build the Gold star schema locally (SQLite equivalent of transform_gold.py).")
    parser.add_argument("--silver", default="verification/silver.db")
    parser.add_argument("--gold", default="verification/gold.db")
    parser.add_argument("--results", default="verification/gold_results.json")
    args = parser.parse_args(argv)

    gold, build_info = build_gold(args.silver, args.gold)
    print("=== Gold build (SQLite equivalent of src/transform_gold.py) ===")
    for table in ("dim_time", "dim_location", "dim_magnitude_band", "dim_weather_condition", "fact_earthquake_events"):
        count = gold.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        print(f"Wrote {table}: {count} rows")
    print(
        f"Silver events read: {build_info['silver_events']}; "
        f"excluded (NULL magnitude): {build_info['excluded_null_magnitude']}; "
        f"fact rows inserted: {build_info['fact_rows_inserted']}"
    )

    checks = run_checks(args.silver, gold)
    print("\n=== Gold data-quality summary ===")
    all_passed = True
    for name, passed, detail in checks:
        all_passed = all_passed and passed
        print(f"[{'PASS' if passed else 'FAIL'}] {name}\n       {detail}")
    print(f"Overall: {'PASS' if all_passed else 'FAIL'}")

    results = analytical_queries(gold)
    print("\n=== Analytical queries ===")
    for title, result in results.items():
        print(f"\n-- {title} --")
        print(" | ".join(result["columns"]))
        for row in result["rows"]:
            print(" | ".join("" if row[c] is None else str(row[c]) for c in result["columns"]))

    payload = {
        "build": build_info,
        "checks": [
            {"name": name, "status": "PASS" if passed else "FAIL", "detail": detail}
            for name, passed, detail in checks
        ],
        "dim_counts": {
            table: gold.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in ("dim_time", "dim_location", "dim_magnitude_band", "dim_weather_condition")
        },
        "queries": results,
    }
    with open(args.results, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)
    print(f"\nResults written to {args.results}")

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
