<div align="center">

# weft

**A local, zero-cloud ELT pipeline and interactive workbench over DuckDB.**

Typed CSV loads · SQL model DAG · Quarantine · Zero-row checks · Retries · Built-in web UI

[![CI](https://github.com/Tuhin-SnapD/weft/actions/workflows/ci.yml/badge.svg)](https://github.com/Tuhin-SnapD/weft/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-%3E%3D3.10-3776ab?logo=python&logoColor=white)
![DuckDB](https://img.shields.io/badge/duckdb-%3E%3D1.0-FFF000?logo=duckdb&logoColor=black)
![Runtime](https://img.shields.io/badge/runtime-local_zero--build-14b8a6)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

<br />

![weft run and weft check in a terminal](docs/demo.gif)

![weft ELT Pipeline Workbench — Overview](docs/ui-overview.png)

</div>

---

`weft` turns raw CSV trip data into tested analytics marts inside a single DuckDB file — runnable with one command, no cloud account, and no external scheduler. It ships with both a **CLI** and a **zero-dependency local web UI** so you can run, inspect, query, and safely break-test every stage of the pipeline.

## Highlights

- **Idempotent by content, not filename.** `meta.loads` stores each source file's SHA-256 hash; rerunning unchanged bytes is a no-op unless `--force` is passed.
- **Honest ingestion with reject tables.** Every CSV is read as text (`all_varchar=true`), cast via `TRY_CAST`, and split into `raw.<table>` and `raw.<table>__rejected` with the exact uncastable column named in `reject_reason`.
- **Plain SQL model DAG.** Models in `models/*.sql` declare `-- depends:` headers; execution order is computed topologically, cycles and missing dependencies are refused, and `--select` rebuilds a model and its downstream dependents, reusing existing upstream tables and building missing prerequisites.
- **Quarantine instead of dropping.** Quality rules route bad trips to `main.trips_quarantine` with a rule name. A reconciliation check asserts `staged = clean + quarantined`, so rows can never vanish silently.
- **Checks are SQL that must find nothing.** Each file in `checks/*.sql` returns the offending rows. A failure prints and displays the actual bad rows, not just a boolean.
- **Explicit retries & run history.** Tasks run with a configurable retry budget and exponential backoff. Every run logs status, attempt count, timing, and error details to `meta.runs`.
- **Zero-dependency Web UI.** Built on Python's stdlib `ThreadingHTTPServer` and offline vanilla HTML/CSS/JS (dark & light themes, custom SVG DAG and charts, no Node/npm build step).

## Quick Start

### macOS / Linux

```bash
git clone https://github.com/Tuhin-SnapD/weft.git
cd weft
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Run the pipeline end-to-end and inspect warehouse state
weft run
weft status

# Launch the interactive web UI workbench
weft ui
```

### Windows (PowerShell)

```powershell
git clone https://github.com/Tuhin-SnapD/weft.git
cd weft
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"

# Run the pipeline end-to-end and inspect warehouse state
.\.venv\Scripts\weft.exe run
.\.venv\Scripts\weft.exe status

# Launch the interactive web UI workbench
.\.venv\Scripts\weft.exe ui
```

Then open **http://127.0.0.1:8765**.

```console
$ weft run
ingest     0.16s  attempts=1
build      0.01s  attempts=1
check      0.02s  attempts=1

$ weft run          # second run skips unchanged CSVs
ingest     0.00s  attempts=1
build      0.02s  attempts=1
check      0.01s  attempts=1
```

## Architecture

```mermaid
flowchart LR
    CSV["CSV Sources<br/>data/*.csv"] --> SHA{"SHA-256 Gate<br/>meta.loads"}
    SHA -- "new / changed / --force" --> RAW["raw.trips / raw.zones<br/>TRY_CAST"]
    SHA -- "unchanged" --> SKIP["No-op (skipped)"]
    RAW -- "cast failed" --> REJ["raw.*__rejected<br/>+ reject_reason"]
    RAW --> STG["main.stg_trips"]
    RAW --> ZON["main.dim_zones"]
    STG --> Q["main.trips_quarantine<br/>quality rules"]
    STG --> FCT["main.fct_trips"]
    ZON --> FCT
    Q --> FCT
    FCT --> AGG["main.agg_borough_hourly"]
    FCT --> CHK["SQL Checks<br/>checks/*.sql (0 rows = pass)"]
    Q --> CHK
    CHK --> LOG["meta.runs<br/>attempts · status · detail"]
```

## Web UI Workbench

Start the workbench anytime with `weft ui --warehouse weft.duckdb --port 8765`. It exposes all pipeline operations directly over the existing Python modules through a thread-safe JSON API.

| View | What you can do |
| --- | --- |
| **Overview** | Interactive 5-stage pipeline flow, KPI summary cards, live row reconciliation bar (`staged = clean + quarantined`), borough revenue chart, recent task runs, tables, and check status. |
| **Ingest & Idempotency** | Compare disk vs `meta.loads` SHA-256 hashes, run **Ingest** or **Force Reload** per source, inspect clean/rejected/schema tabs, and test single CSV rows in an in-memory **`TRY_CAST` & Rejection Sandbox**. |
| **Model DAG** | Explore the dynamic SVG dependency graph parsed from `models/*.sql`, highlight upstream/downstream lineage, read syntax-highlighted SQL, preview rows, and trigger **`Build --select <model>`**. |
| **Quarantine** | Filter quarantined trips by rule (`duration_over_six_hours`, `negative_total`), inspect highlighted offending metrics, verify reconciliation, and view `models/trips_quarantine.sql`. |
| **Data Checks** | Inspect and re-run every SQL check with offending rows, plus run a **Break-a-Check Sandbox** that injects bad rows inside a rolled-back transaction (`negative_total`, `unknown_zone`, `over_duration`). |
| **Analytics & Marts** | Offline SVG charts (trips & revenue by borough, hourly demand filterable by borough, duration and fare histograms, top 10 zones), `main.agg_borough_hourly`, and a searchable/sortable/paginated `main.fct_trips` explorer. |
| **Runs & Retries** | Review `meta.runs` grouped by `run_id` with duration, attempt counts, and error details, plus run an isolated **Retry & Exponential Backoff Simulator**. |
| **SQL Console** | Run read-only DuckDB queries (`SELECT`, `WITH`, `DESCRIBE`, `SHOW`, `SUMMARIZE`, `EXPLAIN`, `PRAGMA`) inside a rolled-back transaction with schema browser and one-click presets. |

### Screenshots

<table>
  <tr>
    <td width="50%" align="center">
      <img src="docs/ui-ingest.png" alt="Ingest and Idempotency view" /><br />
      <sub><b>Ingest &amp; Idempotency</b> — SHA-256 gating, raw preview, and in-memory <code>TRY_CAST</code> sandbox</sub>
    </td>
    <td width="50%" align="center">
      <img src="docs/ui-models.png" alt="Model DAG view" /><br />
      <sub><b>Model DAG</b> — dynamic lineage, downstream <code>--select</code> highlighting, SQL &amp; preview</sub>
    </td>
  </tr>
  <tr>
    <td width="50%" align="center">
      <img src="docs/ui-quarantine.png" alt="Quarantine view" /><br />
      <sub><b>Quarantine</b> — isolated rule violations with highlighted metrics and rule SQL</sub>
    </td>
    <td width="50%" align="center">
      <img src="docs/ui-checks.png" alt="Data Checks Break-a-Check Sandbox" /><br />
      <sub><b>Data Checks</b> — offending-row assertions with rolled-back Break-a-Check sandbox</sub>
    </td>
  </tr>
  <tr>
    <td colspan="2" align="center">
      <img src="docs/ui-analytics.png" alt="Analytics and Marts view" width="90%" /><br />
      <sub><b>Analytics &amp; Marts</b> — offline SVG charts, <code>agg_borough_hourly</code>, and searchable <code>fct_trips</code> explorer</sub>
    </td>
  </tr>
</table>

## CLI Reference

Common options work **before or after** any subcommand:

| Flag | Default | Description |
| --- | --- | --- |
| `--warehouse` | `weft.duckdb` | Path to the DuckDB warehouse file |
| `--models` | `models/` | Directory containing model SQL files |
| `--checks` | `checks/` | Directory containing check SQL files |

| Command | Description |
| --- | --- |
| `weft ingest [--force]` | Read CSVs as text, cast via `TRY_CAST`, write clean + `__rejected` tables, record SHA-256 in `meta.loads` |
| `weft build [--select MODEL ...]` | Run SQL models in topological order; `--select` rebuilds the named models, downstream dependents, and missing prerequisites |
| `weft check` | Run all SQL checks in `checks/`; exits `1` if any check returns rows |
| `weft run [--force] [--select ...] [--retries N]` | Run `ingest → build → check` as one orchestrated run with retries (default `2`) logged to `meta.runs` |
| `weft status` | Print loaded sources from `meta.loads` and recent task runs from `meta.runs` |
| `weft ui [--host H] [--port P] [--no-browser]` | Start the local web UI workbench (default `127.0.0.1:8765`) |

A selected build assumes already-materialized upstream dependencies are current.
It rebuilds each named model and every downstream dependent in dependency order,
also building any missing prerequisite (and its dependents). For example,
`weft build --select stg_trips` refreshes quarantine, fact and hourly aggregate
tables; `weft build --select fct_trips` refreshes the fact and aggregate while
leaving existing staging and dimension tables alone. Model replacements are
atomic, so a failed downstream model does not leave a partially replaced set.

`weft run --select ...` first ingests the raw inputs. If any input is actually
reloaded during that run, it rebuilds all models and reports the full refresh:
the graph declares model dependencies, not raw-source lineage. If ingest skips
every input, the normal selection applies. After a separate manual ingest,
select the affected model roots or run a full build to ensure freshness.

## Verified Sample Data Evidence

On the 266-row sample dataset shipped in `data/`:

- **266** rows staged, **262** clean (`main.fct_trips`), **4** quarantined (`main.trips_quarantine`): 3 trips lasting over six hours (`duration_over_six_hours`) and 1 with a negative total (`negative_total`).
- **0** rows rejected at load time across both `trips` (266) and `zones` (265).
- **265** rows in `main.dim_zones`; every trip resolves both pickup and dropoff location IDs to a known zone.
- **10** rows in `main.agg_borough_hourly`; Manhattan accounts for **221** trips and **$4,173.78** of **$5,619.86** total sample revenue.
- **8/8** SQL checks pass; a second `weft run` skips ingest (`0.00s`) and leaves `main.fct_trips` at **262** rows.

## Extending weft

**Add a model** — drop a `.sql` file in `models/`. Its filename becomes `main.<name>`, and `-- depends:` controls ordering automatically (and updates the UI DAG):

```sql
-- depends: fct_trips
-- description: daily trip counts and revenue summary
SELECT
    pickup_date,
    count(*)                    AS trips,
    round(sum(total_amount), 2) AS revenue
FROM main.fct_trips
GROUP BY 1
ORDER BY 1
```

**Add a check** — drop a `.sql` file in `checks/` that returns offending rows:

```sql
-- name: fct_tip_non_negative
-- description: no clean trip has a negative tip
SELECT trip_id, tip_amount FROM main.fct_trips WHERE tip_amount < 0
```

## Project Layout

```text
weft/
  cli.py           command-line interface (ingest, build, check, run, status, ui)
  warehouse.py     DuckDB connection, schemas (raw, meta), bookkeeping tables
  ingest.py        SHA-256 idempotent CSV loader with TRY_CAST & reject tables
  models.py        -- depends: parser, topological sort, cycle check, builder
  checks.py        zero-row SQL check discovery and runner
  orchestrator.py  retry loop with exponential backoff and meta.runs logging
  ui.py            stdlib ThreadingHTTPServer API & static file server
  ui_static/       offline HTML/CSS/JS workbench (no build step)
models/            SQL models ordered by -- depends: headers
checks/            SQL data quality assertions
data/              sample trip CSV and taxi zone lookup
tests/             pytest suite (ingest, models, checks, orchestrator, UI API)
docs/              UI screenshots used in this README
```

## Testing

```bash
python -m pytest tests -q
```

```console
..........................................                               [100%]
42 passed
```

Tests cover idempotent loads, `--force` reloads, uncastable timestamp rejection with column naming, dependency ordering, cycle/missing-dep refusal, downstream `--select`, reuse and creation of prerequisites, atomic rollback, failing checks on broken fact tables, retry recovery and exhaustion logging, read-only SQL console guards, rolled-back check-break simulations, in-memory `TRY_CAST` testing, and retry simulation.

## What It Intentionally Does Not Do

- **No cloud warehouse.** Runs on a local DuckDB file — no BigQuery, Snowflake, or Spark bindings.
- **No dbt.** The model runner is plain Python over SQL; no macros, Jinja, or incremental materialisations.
- **No scheduler.** `run` executes once; no Airflow, Dagster, cron, or partition backfills.
- **Full refresh only.** Every selected model rebuilds cleanly via `CREATE OR REPLACE TABLE`.
- **No streaming.** Batch CSV files only.

## License

MIT. See [LICENSE](LICENSE).
