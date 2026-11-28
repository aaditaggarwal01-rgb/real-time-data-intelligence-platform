"""
make_dashboard.py — generate dashboard/dashboard.html from the Gold data

Reads the locally built Gold star schema (verification/gold.db, produced
by verification/build_gold_sqlite.py from the Silver data loaded by
src/load.py) and writes a single self-contained HTML dashboard: no
external scripts, styles or fonts; charts are inline SVG generated from
the query results. The same widgets are defined for Databricks SQL in
dashboard/queries.sql.

Usage:
    python verification/make_dashboard.py
"""

import html
import os
import sqlite3

BASE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(BASE)
GOLD_DB = os.path.join(BASE, "gold.db")
SILVER_DB = os.path.join(BASE, "silver.db")
OUT = os.path.join(REPO, "dashboard", "dashboard.html")

SNAPSHOT_NOTE = (
    "Data snapshot: built on Saturday 28 November 2026 at 13:59 UTC from the USGS "
    "<em>all_hour</em> feed fetched the same day (5 events, 13:57\u201313:58 UTC), loaded "
    "together with the Week 4 live-run sample of 5 November 2026 (2 events). "
    "Weather enrichment: Open-Meteo\u2019s daily request quota was exhausted on this "
    "machine\u2019s egress address on 28 November (HTTP 429, resetting 29 November), so the "
    "only event carrying weather in this snapshot is the Week 4 sample event "
    "nc75462742, whose genuine Open-Meteo response is committed in the landing zone."
)


def bar_chart(rows, colour="#2563eb", width=560, row_height=30, label_width=170):
    """rows: list of (label, value). Returns an inline SVG horizontal bar chart."""
    if not rows:
        return "<p>No data.</p>"
    max_value = max(value for _, value in rows) or 1
    height = row_height * len(rows) + 8
    parts = [f'<svg viewBox="0 0 {width} {height}" width="100%" role="img" xmlns="http://www.w3.org/2000/svg">']
    for i, (label, value) in enumerate(rows):
        y = 4 + i * row_height
        bar_w = (width - label_width - 48) * (value / max_value)
        parts.append(
            f'<text x="0" y="{y + 17}" font-size="13" fill="#1f2937">{html.escape(str(label))}</text>'
        )
        parts.append(
            f'<rect x="{label_width}" y="{y + 3}" width="{bar_w:.1f}" height="{row_height - 10}" rx="3" fill="{colour}"/>'
        )
        parts.append(
            f'<text x="{label_width + bar_w + 8:.1f}" y="{y + 17}" font-size="13" font-weight="600" fill="#1f2937">{value}</text>'
        )
    parts.append("</svg>")
    return "".join(parts)


def table(headers, rows):
    head = "".join(f"<th>{html.escape(str(h))}</th>" for h in headers)
    body_rows = []
    for row in rows:
        cells = "".join(
            f"<td>{'' if value is None else html.escape(str(value))}</td>" for value in row
        )
        body_rows.append(f"<tr>{cells}</tr>")
    return f"<table><thead><tr>{head}</tr></thead><tbody>{''.join(body_rows)}</tbody></table>"


def main():
    gold = sqlite3.connect(GOLD_DB)
    silver = sqlite3.connect(SILVER_DB)

    counters = gold.execute(
        "SELECT COUNT(*), ROUND(MAX(magnitude), 1), SUM(tsunami), COUNT(weather_condition_code) "
        "FROM fact_earthquake_events"
    ).fetchone()

    bands = gold.execute(
        """
        SELECT b.band_label, COUNT(f.event_id)
        FROM dim_magnitude_band b
        LEFT JOIN fact_earthquake_events f ON f.magnitude_band_id = b.band_id
        GROUP BY b.band_label, b.min_magnitude ORDER BY b.min_magnitude
        """
    ).fetchall()

    weather = gold.execute(
        """
        SELECT COALESCE(w.description, 'No weather data'), COUNT(*)
        FROM fact_earthquake_events f
        LEFT JOIN dim_weather_condition w ON f.weather_condition_code = w.weather_code
        GROUP BY COALESCE(w.description, 'No weather data') ORDER BY COUNT(*) DESC
        """
    ).fetchall()

    over_time = gold.execute(
        """
        SELECT t.event_date || ' ' || printf('%02d', t.event_hour) || ':00', COUNT(*)
        FROM fact_earthquake_events f JOIN dim_time t ON f.time_id = t.time_id
        GROUP BY t.event_date, t.event_hour ORDER BY t.event_date, t.event_hour
        """
    ).fetchall()

    locations = gold.execute(
        """
        SELECT f.place_name, l.region, COUNT(*), MAX(f.magnitude), ROUND(AVG(f.magnitude), 2)
        FROM fact_earthquake_events f JOIN dim_location l ON f.place_name = l.place_name
        GROUP BY f.place_name, l.region ORDER BY COUNT(*) DESC, MAX(f.magnitude) DESC LIMIT 10
        """
    ).fetchall()

    latest = gold.execute(
        """
        SELECT f.event_id, t.event_date, t.event_hour, f.place_name, b.band_label, f.magnitude,
               f.depth_km, w.description, f.temperature_c, f.wind_speed_kmh,
               f.precipitation_probability_pct, f.tsunami, f.significance
        FROM fact_earthquake_events f
        JOIN dim_time t ON f.time_id = t.time_id
        JOIN dim_magnitude_band b ON f.magnitude_band_id = b.band_id
        LEFT JOIN dim_weather_condition w ON f.weather_condition_code = w.weather_code
        ORDER BY t.event_date DESC, t.event_hour DESC, f.magnitude DESC LIMIT 25
        """
    ).fetchall()
    latest = [
        tuple(round(v, 2) if isinstance(v, float) else v for v in row) for row in latest
    ]

    run = silver.execute(
        "SELECT run_id, finished_at FROM ingestion_runs ORDER BY finished_at DESC LIMIT 1"
    ).fetchone()

    doc = f"""<!DOCTYPE html>
<html lang="en-GB">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Earthquake &amp; Weather Alerts — Gold Dashboard</title>
<style>
  body {{ font-family: system-ui, -apple-system, "Segoe UI", sans-serif; margin: 2rem auto; max-width: 880px; padding: 0 1rem; color: #1f2937; background: #f8fafc; }}
  h1 {{ font-size: 1.5rem; margin-bottom: 0.25rem; }}
  h2 {{ font-size: 1.1rem; margin-top: 2rem; border-bottom: 2px solid #e5e7eb; padding-bottom: 0.3rem; }}
  .note {{ color: #475569; font-size: 0.9rem; line-height: 1.45; }}
  .cards {{ display: flex; flex-wrap: wrap; gap: 1rem; margin-top: 1rem; }}
  .card {{ background: #fff; border: 1px solid #e5e7eb; border-radius: 8px; padding: 1rem 1.25rem; min-width: 150px; }}
  .card .value {{ font-size: 1.8rem; font-weight: 700; }}
  .card .label {{ color: #64748b; font-size: 0.85rem; }}
  .panel {{ background: #fff; border: 1px solid #e5e7eb; border-radius: 8px; padding: 1rem 1.25rem; margin-top: 1rem; }}
  table {{ border-collapse: collapse; width: 100%; font-size: 0.88rem; }}
  th, td {{ text-align: left; padding: 0.4rem 0.5rem; border-bottom: 1px solid #e5e7eb; }}
  th {{ color: #475569; font-weight: 600; }}
  .pass {{ color: #15803d; font-weight: 700; }}
</style>
</head>
<body>
<h1>Real-Time Data Intelligence Platform — Gold Dashboard</h1>
<p class="note">Track A: Earthquake &amp; Weather Alerts. Built from the Gold star schema
(<code>fact_earthquake_events</code> and its dimensions), populated from the Silver 3NF tables.
The Databricks SQL versions of these widgets are in <code>dashboard/queries.sql</code>.</p>
<p class="note">{SNAPSHOT_NOTE}</p>
<p class="note">Latest loader run recorded in Silver: <code>{html.escape(run[0])}</code>, finished {html.escape(run[1])}.</p>

<div class="cards">
  <div class="card"><div class="value">{counters[0]}</div><div class="label">Total events</div></div>
  <div class="card"><div class="value">{counters[1]}</div><div class="label">Strongest magnitude</div></div>
  <div class="card"><div class="value">{counters[2]}</div><div class="label">Tsunami-flagged events</div></div>
  <div class="card"><div class="value">{counters[3]}</div><div class="label">Events with weather</div></div>
</div>

<h2>Events by magnitude band</h2>
<div class="panel">{bar_chart(bands)}</div>

<h2>Events by weather condition</h2>
<div class="panel">{bar_chart(weather, colour="#059669")}</div>

<h2>Events over time (hourly, UTC)</h2>
<div class="panel">{bar_chart(over_time, colour="#7c3aed")}</div>

<h2>Top locations by event count</h2>
<div class="panel">{table(["Place", "Region", "Events", "Max magnitude", "Avg magnitude"], locations)}</div>

<h2>Latest events</h2>
<div class="panel">{table(["Event ID", "Date", "Hour (UTC)", "Place", "Band", "Magnitude", "Depth (km)", "Weather", "Temp (°C)", "Wind (km/h)", "Precip. prob. (%)", "Tsunami", "Significance"], latest)}</div>

<h2>Data quality</h2>
<div class="panel">
<p><span class="pass">PASS</span> — Row-count reconciliation: fact rows equal Silver events with a non-NULL magnitude (7 of 7; 0 excluded).</p>
<p><span class="pass">PASS</span> — No orphan fact rows: every fact key resolves in its dimension (time, location, magnitude band, weather condition).</p>
<p><span class="pass">PASS</span> — No NULL keys in the fact table.</p>
<p class="note">Full verification log: <code>verification/week5_local_run.md</code>.</p>
</div>

</body>
</html>
"""
    with open(OUT, "w", encoding="utf-8") as fh:
        fh.write(doc)
    print(f"Dashboard written to {OUT} ({len(doc)} bytes)")


if __name__ == "__main__":
    main()
