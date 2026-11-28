-- queries.sql — dashboard widget queries for the Gold star schema
-- Real-Time Data Intelligence Platform (Track A: Earthquake & Weather Alerts)
--
-- Target tables (Unity Catalog, Delta Lake), built by
-- notebooks/03_gold_transform.py / src/transform_gold.py:
--   workspace.gold.fact_earthquake_events
--   workspace.gold.dim_time, workspace.gold.dim_location,
--   workspace.gold.dim_magnitude_band, workspace.gold.dim_weather_condition
--
-- Paste each query into a Databricks SQL dashboard widget (or a SQL
-- editor) against the `workspace` catalog. Change the catalog/schema
-- prefix if the Gold tables were written elsewhere.

-- ---------------------------------------------------------------------
-- Widget 1: Events by magnitude band (bar chart)
-- ---------------------------------------------------------------------
SELECT
    b.band_label AS magnitude_band,
    COUNT(*) AS events
FROM workspace.gold.fact_earthquake_events AS f
JOIN workspace.gold.dim_magnitude_band AS b
    ON f.magnitude_band_id = b.band_id
GROUP BY b.band_label, b.min_magnitude
ORDER BY b.min_magnitude;

-- ---------------------------------------------------------------------
-- Widget 2: Events by weather condition (bar chart)
-- Only events that have a weather observation appear here; the fact
-- table's weather_condition_code is NULL where no weather was fetched.
-- ---------------------------------------------------------------------
SELECT
    COALESCE(w.description, 'No weather data') AS weather_condition,
    COUNT(*) AS events
FROM workspace.gold.fact_earthquake_events AS f
LEFT JOIN workspace.gold.dim_weather_condition AS w
    ON f.weather_condition_code = w.weather_code
GROUP BY COALESCE(w.description, 'No weather data')
ORDER BY events DESC;

-- ---------------------------------------------------------------------
-- Widget 3: Events over time (line/area chart, hourly)
-- ---------------------------------------------------------------------
SELECT
    t.event_date,
    t.event_hour,
    COUNT(*) AS events
FROM workspace.gold.fact_earthquake_events AS f
JOIN workspace.gold.dim_time AS t
    ON f.time_id = t.time_id
GROUP BY t.event_date, t.event_hour
ORDER BY t.event_date, t.event_hour;

-- ---------------------------------------------------------------------
-- Widget 4: Top locations by event count (bar chart / table)
-- ---------------------------------------------------------------------
SELECT
    f.place_name,
    l.region,
    COUNT(*) AS events,
    MAX(f.magnitude) AS max_magnitude,
    ROUND(AVG(f.magnitude), 2) AS avg_magnitude
FROM workspace.gold.fact_earthquake_events AS f
JOIN workspace.gold.dim_location AS l
    ON f.place_name = l.place_name
GROUP BY f.place_name, l.region
ORDER BY events DESC, max_magnitude DESC
LIMIT 10;

-- ---------------------------------------------------------------------
-- Widget 5: Latest events (table)
-- ---------------------------------------------------------------------
SELECT
    f.event_id,
    t.event_date,
    t.event_hour,
    f.place_name,
    b.band_label AS magnitude_band,
    f.magnitude,
    f.depth_km,
    w.description AS weather_condition,
    f.temperature_c,
    f.wind_speed_kmh,
    f.precipitation_probability_pct,
    f.tsunami,
    f.significance
FROM workspace.gold.fact_earthquake_events AS f
JOIN workspace.gold.dim_time AS t
    ON f.time_id = t.time_id
JOIN workspace.gold.dim_magnitude_band AS b
    ON f.magnitude_band_id = b.band_id
LEFT JOIN workspace.gold.dim_weather_condition AS w
    ON f.weather_condition_code = w.weather_code
ORDER BY t.event_date DESC, t.event_hour DESC, f.magnitude DESC
LIMIT 25;

-- ---------------------------------------------------------------------
-- Widget 6 (optional counters): headline numbers for the dashboard top
-- ---------------------------------------------------------------------
SELECT
    COUNT(*) AS total_events,
    ROUND(MAX(magnitude), 1) AS strongest_magnitude,
    SUM(tsunami) AS tsunami_flagged_events,
    COUNT(weather_condition_code) AS events_with_weather
FROM workspace.gold.fact_earthquake_events;
