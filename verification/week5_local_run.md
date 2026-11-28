# Week 5 local verification run — Saturday 28 November 2026

End-to-end local run of the pipeline: fresh ingestion with `src/ingest.py`,
Silver load with `src/load.py`, Gold star-schema build applying the
transform logic of `src/transform_gold.py`, the three data-quality checks,
and analytical queries against `fact_earthquake_events`. The Gold data
from this run also generated `dashboard/dashboard.html`.

**Method note (read first).** The Gold build in this local proof used the
**SQL equivalent** of the transform (`verification/build_gold_sqlite.py`,
which implements the same rules and the same three checks against the
SQLite Silver database). Running `src/transform_gold.py` itself under
local PySpark was attempted in earnest — see "PySpark attempt" at the end
of this log — but a local Spark session cannot start cleanly in this
sandbox, so the PySpark script was **not** executed here. It remains the
Databricks deliverable, unchanged. Every number below comes from a run
that actually happened.

## 1. Ingestion — `src/ingest.py` (fresh data, 28 November 2026)

Command (run twice; virtual environment with `requests` 2.34.2):

```
.venv/bin/python src/ingest.py --landing-dir landing_zone --feed all_hour --max-events 20
```

Run 1 (13:57:14 UTC) and run 2 (13:58:40 UTC) each fetched the USGS
`all_hour` feed successfully — **5 earthquake events** in each snapshot:

| Event ID | Magnitude | Place | Occurred (UTC) |
|---|---|---|---|
| ci41581056 | 1.67 | 26 km NW of Ocotillo, CA | 2026-11-28 13:51:30 |
| nc75470831 | 1.74 | 4 km WSW of Colma, CA | 2026-11-28 13:30:09 |
| ci41581048 | 1.48 | 6 km N of Lake Henshaw, CA | 2026-11-28 13:28:58 |
| nc75470826 | 2.13 | 2 km N of The Geysers, CA | 2026-11-28 13:27:17 |
| us6000ue3p | 6.7 | 62 km NNW of Yelizovo, Russia | 2026-11-28 13:15:06 |

Files written: `landing_zone/usgs/2026-11-28/earthquakes_all_hour_20261128T135714Z.geojson`,
`..._20261128T135840Z.geojson`, and manifests
`landing_zone/_manifests/run_20261128T135714Z.json` /
`run_20261128T135840Z.json`.

**Weather enrichment was blocked by Open-Meteo, not by the code.** All
ten weather lookups (five per run) failed with HTTP 429. A direct probe
of the API returned:

```
HTTP/1.1 429 Too Many Requests
X-RateLimit-Limit: 10000.0
X-RateLimit-Remaining: 0.0
Retry-After: 36074
{"reason":"Daily API request limit exceeded. Please try again tomorrow.","error":true}
```

The daily quota for this machine's shared egress address was already
exhausted; it resets on 29 November 2026 at 00:00 UTC. `ingest.py`
handled the failures as designed (warning per event, run completes).
Consequence for this snapshot: today's five events carry no weather. The
one weather row in Silver is the genuine Open-Meteo response from the
Week 4 live run (5 November 2026, for event `nc75462742`), committed in
the landing zone — see §2.

## 2. Silver load — `src/load.py`

**Bug found and fixed.** The first load attempt crashed:

```
sqlite3.IntegrityError: NOT NULL constraint failed: places.longitude
```

Cause: the Week 4 sample file
`landing_zone/usgs/2026-11-05/earthquakes_all_hour_sample.geojson` uses a
flattened feature shape (attributes at the top level, ISO timestamps, no
`properties`/`geometry`), which `load.py` did not recognise, so it read
NULL coordinates for the sample events. Fix (in `src/load.py`, backwards
compatible): a `feature_fields()` normaliser that handles both the
standard USGS GeoJSON shape and the flattened shape, plus an
`iso_timestamp()` helper accepting epoch milliseconds or an ISO string.
The standard path is byte-for-byte the old behaviour.

One supporting action: the Week 4 weather sample was committed as
`weather_nc75462742_sample.json`, a filename the loader cannot parse (it
extracts the event ID from the `weather_<event>_<timestamp>.json`
pattern). A byte-identical copy was added under the loader's naming
convention with the sample's true fetch stamp:
`landing_zone/open_meteo/2026-11-05/weather_nc75462742_20261105T131501Z.json`
(verified identical with `cmp`). The original sample file is untouched;
the loader still skips it with a warning, as the log shows.

Load command and output (fresh database `verification/silver.db`):

```
.venv/bin/python src/load.py --landing-dir landing_zone --db verification/silver.db

INFO Loaded 2 events from landing_zone/usgs/2026-11-05/earthquakes_all_hour_sample.geojson
INFO Loaded 5 events from landing_zone/usgs/2026-11-28/earthquakes_all_hour_20261128T135714Z.geojson
INFO Loaded 5 events from landing_zone/usgs/2026-11-28/earthquakes_all_hour_20261128T135840Z.geojson
INFO Loaded weather for nc75462742 from landing_zone/open_meteo/2026-11-05/weather_nc75462742_20261105T131501Z.json
WARNING Skipping landing_zone/open_meteo/2026-11-05/weather_nc75462742_sample.json: filename does not carry an event id
INFO Run 20261128T135956Z complete: 12 events, 1 weather rows
```

Silver contents afterwards (the two ingest runs overlap, so 12 records
seen become 7 distinct events after the loader's idempotent upsert):

| Table | Rows |
|---|---|
| `earthquake_events` | 7 |
| `places` | 7 |
| `weather_observations` | 1 |
| `ingestion_runs` | 1 |
| Events with NULL magnitude | 0 |

The seven events are the five fresh ones above plus the two Week 4
sample events (`nc75462742`, M0.75, The Geysers CA, 2026-11-05 12:46 UTC;
`hv75068896`, M1.7, Pāhala Hawaii, 2026-11-05 12:25 UTC). The weather row
is for `nc75462742`: observed 2026-11-05 05:15 (America/Los_Angeles),
9.3 °C, humidity 50%, wind 13.9 km/h, precipitation probability 0%,
weather code 0.

## 3. Gold build — SQL equivalent of `src/transform_gold.py`

Command: `.venv/bin/python verification/build_gold_sqlite.py`
(creates `verification/gold.db` from `sql/star_schema.sql`, applies the
transform rules of `src/transform_gold.py` exactly, runs the same three
checks, and writes `verification/gold_results.json`).

```
=== Gold build (SQLite equivalent of src/transform_gold.py) ===
Wrote dim_time: 2 rows
Wrote dim_location: 7 rows
Wrote dim_magnitude_band: 6 rows
Wrote dim_weather_condition: 21 rows
Wrote fact_earthquake_events: 7 rows
Silver events read: 7; excluded (NULL magnitude): 0; fact rows inserted: 7
```

Dimension notes: `dim_time` has 2 rows because the seven events fall in
two distinct hours (2026-11-05T12 and 2026-11-28T13). No weather code
outside the WMO seed list occurred, so no `Unknown (code N)` rows were
needed in `dim_weather_condition`.

### Data-quality checks

```
=== Gold data-quality summary ===
[PASS] Row-count reconciliation (fact == Silver events with non-NULL magnitude)
       Silver events: 7; excluded (NULL magnitude): 0; expected fact rows: 7; actual fact rows: 7
[PASS] No orphan fact rows (every fact key resolves in its dimension)
       time_id: 0; place_name: 0; magnitude_band_id: 0; weather_condition_code: 0
[PASS] No NULL keys in fact_earthquake_events
       event_id: 0; time_id: 0; place_name: 0; magnitude_band_id: 0
Overall: PASS
```

## 4. Analytical queries against `fact_earthquake_events`

The queries are the local equivalents of widgets 1–4 and 6 in
`dashboard/queries.sql`. Real outputs from this run:

**Events by magnitude band**

| Magnitude band | Events |
|---|---|
| Micro (< 2.0) | 5 |
| Minor (2.0–3.9) | 1 |
| Strong (6.0–6.9) | 1 |

**Events by weather condition**

| Weather condition | Events |
|---|---|
| No weather data | 6 |
| Clear sky | 1 |

**Events over time (hourly, UTC)**

| Date | Hour | Events |
|---|---|---|
| 2026-11-05 | 12 | 2 |
| 2026-11-28 | 13 | 5 |

**Top locations by event count** (all seven locations have one event
each; ordered by strongest magnitude)

| Place | Region | Events | Max magnitude | Avg magnitude |
|---|---|---|---|---|
| 62 km NNW of Yelizovo, Russia | Russia | 1 | 6.7 | 6.7 |
| 2 km N of The Geysers, CA | CA | 1 | 2.13 | 2.13 |
| 4 km WSW of Colma, CA | CA | 1 | 1.74 | 1.74 |
| 22 km N of Pāhala, Hawaii | Hawaii | 1 | 1.7 | 1.7 |
| 26 km NW of Ocotillo, CA | CA | 1 | 1.67 | 1.67 |
| 6 km N of Lake Henshaw, CA | CA | 1 | 1.48 | 1.48 |
| 6 km WNW of The Geysers, CA | CA | 1 | 0.75 | 0.75 |

**Headline counters**

| Total events | Strongest magnitude | Tsunami-flagged events | Events with weather |
|---|---|---|---|
| 7 | 6.7 | 1 | 1 |

(The tsunami-flagged event is the M6.7 near Yelizovo, Russia,
`us6000ue3p`, significance 691, depth 188.42 km.)

## 5. Dashboard

`dashboard/dashboard.html` was generated from this run's Gold data by
`verification/make_dashboard.py` — a single self-contained file (8,505
bytes; inline SVG charts, no external requests) with the headline
counters, events by magnitude band, events by weather condition, events
over time, top locations, the latest-events table, the data-quality
summary, and the snapshot note including the Open-Meteo caveat above.

## 6. PySpark attempt — what was tried, and why the local proof used SQL

`src/transform_gold.py` was **not** executed locally. The attempt, in
order:

1. Installed OpenJDK 17 (17.0.21.1) — no Java was present initially.
2. Installed `pyspark` 3.5.3 and `delta-spark` 3.2.0 into the project
   virtual environment (the first attempt failed on the small `/tmp`
   tmpfs; retried successfully with `TMPDIR` on the home disk).
3. `delta.configure_spark_with_delta_pip` resolves the Delta JARs from
   Maven Central via Ivy at session start. Behind this sandbox's egress
   proxy that failed twice: first with SSL errors (the JVM ignores the
   `http_proxy` environment variables), then, with the proxy passed to
   the JVM explicitly and the Ivy cache cleared, with
   `java.util.NoSuchElementException` from Ivy.
4. Worked around Maven by downloading the five Delta JARs directly with
   curl into `verification/jars/` (delta-spark, delta-storage,
   delta-kernel-api, delta-kernel-defaults, antlr4-runtime) and
   configuring the Delta catalog manually (`verification/run_transform_gold_local.py`,
   which registers the Silver tables as Delta tables in a local
   `spark_catalog` and calls `transform_gold.main()` unchanged).
5. The Spark session then failed during context initialisation with
   `java.lang.IllegalArgumentException: Too large frame: 7887337201013378924`
   in Netty's `TransportFrameDecoder`, both with default networking and
   with the driver forced onto 127.0.0.1. The frame's first bytes decode
   to the ASCII text `muse: Ol` — i.e. the sandbox's own infrastructure
   answers Spark's RPC ports with unrelated text, corrupting the
   handshake. Plain Python loopback sockets work normally, so this is a
   JVM/Spark-specific interference in this sandbox, not a data or code
   problem.

At that point the local PySpark route had had a reasonable effort, and
the fallback sanctioned for this verification — the identical transform
logic in SQL — was used instead (§3). `src/transform_gold.py` and
`notebooks/03_gold_transform.py` were also reviewed statically: same band
and weather seeds, same latest-weather window logic, same three checks;
both files compile cleanly. No bugs were found in either; the only code
bug this run exposed was the `load.py` one fixed in §2.

## Files added or changed by this verification

- `src/load.py` — fixed (flattened-sample support; see §2).
- `landing_zone/usgs/2026-11-28/` — two fresh GeoJSON snapshots.
- `landing_zone/open_meteo/2026-11-05/weather_nc75462742_20261105T131501Z.json` — byte-identical copy of the Week 4 sample under the loader's naming convention.
- `landing_zone/_manifests/run_20261128T135714Z.json`, `run_20261128T135840Z.json`.
- `dashboard/dashboard.html` — generated dashboard.
- `verification/` — `silver.db`, `gold.db`, `gold_results.json`,
  `silver_export/` (JSON export of Silver used by the PySpark harness),
  `jars/` (Delta JARs), `build_gold_sqlite.py`,
  `run_transform_gold_local.py`, `make_dashboard.py`, and this log.
