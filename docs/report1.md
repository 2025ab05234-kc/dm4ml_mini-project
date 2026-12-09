# Report 1

## 1. Project charter (half a page)

We want to flag machines likely to break down in seven days so planners can prioritize maintenance. Evaluation will be out of time (PR-AUC and precision among the top 10%); model results are not ready.

Each snapshot is one machine/day at midnight UTC after that date. Features must be available before then (`features_asof_ts < snapshot_ts`). `downtime_reason`, `repair_order_raised_at`, `closed_at`, and technician notes may leak future information.

## 2. Architecture and storage choices (1 page)

```mermaid
graph TD
    subgraph Sources ["Where the data starts"]
        direction LR
        DB[("Machine database")]
        API["Maintenance tickets"]
        CSV["Shift logs"]
        JSONL["Sensor readings"]
    end

    Ingest["Ingestion<br/>loads changes and new files"]
    Raw[("DuckDB warehouse<br/>raw tables")]
    Staging["dbt staging view<br/>typed machine data"]
    Next["Further work<br/>marts, training set, MLflow"]

    DB --> Ingest
    API --> Ingest
    CSV --> Ingest
    JSONL --> Ingest
    Ingest --> Raw
    Raw --> Staging
    Staging -.-> Next

    classDef incomplete stroke-dasharray: 5 5, stroke:#888, color:#888, fill:#f9f9f9;
    class Next incomplete;
```

Inputs are `data/sources/plant.sqlite` (machines), the mock API at `http://127.0.0.1:8765/tickets`, `data/sources/shift_logs/*.csv|*.json`, and `data/sources/sensor_events/*.jsonl`. `src/ingest.py` loads `raw.machines`, `raw.maintenance_tickets`, `raw.shift_logs`, and `raw.sensor_readings` into `data/warehouse/torqueworks.duckdb`. It pages tickets (up to 200 per request), retries HTTP 503s, stores watermarks in `raw._ingest_state`, and tracks loaded files in `raw._ingested_files`. Raw keeps the received values so they can be checked or reprocessed.

The only dbt SQL model on `main` is `staging.stg_machines`, a typed view over `raw.machines`; its tests are defined in `_staging.yml`. There are no marts models yet. `src/features.py` still has placeholder SQL, and the saved 2026-12-05 scorecard shows no training set or MLflow runs. The dashed arrow marks that unfinished work.

Same 50,000 sensor rows and 10 columns; median of five reads after warm-up:

| Format           |             Size |     Read |
| ---------------- | ---------------: | -------: |
| CSV              |  6,557,628 bytes | 0.0362 s |
| JSON Lines       | 14,407,513 bytes | 0.1429 s |
| Parquet (Snappy) |  1,981,471 bytes | 0.0151 s |

Parquet was smallest and fastest, so use it for curated exports. Inputs stay in their source formats.

## 3. Data contracts (1 page + the YAML files in /contracts)

`contracts/` records each source's owner, delivery, freshness, and checks.

| Source   | Owner, delivery, freshness                                | Main checks                                                                              |
| -------- | --------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| Machines | Plant IT; SQLite; `updated_at`, 24h max                 | Unique ID; line A-D; update time after creation.                                         |
| Tickets  | Plant Maintenance; paginated API; `updated_at`, 24h max | Unique ID; known machine; breakdown has `failure_at`.                                  |
| Shifts   | Production; daily CSV/JSON; after shift, 24h max          | Unique machine/date/shift; shift A-C; blank downtime stays null.                         |
| Sensors  | Condition Monitoring; JSON Lines, ~30 min; up to 72h late | Known machine; duplicates kept in raw; handle Line D clock drift and Line C unit change. |

## 4. Ingestion (1.5 pages)

`src/ingest.py` upserts machines and tickets using `updated_at`; ticket pages are capped at 200 and HTTP 503 is retried. API v2 fields map to the fixed columns. File ledgers prevent repeat loads; shift-date replacements are transactional. Sensor duplicates stay in raw and late readings load when received.

Two consecutive runs added no rows:

```text
=== python -m src.ingest
machines: 0 new or changed rows
tickets: 0 new or changed rows
shift logs: 0 new rows from 0 files
sensor readings: 0 new events from 0 files
  raw.machines                        44 rows
  raw.maintenance_tickets            769 rows
  raw.shift_logs                  22,768 rows
  raw.sensor_readings            359,475 rows
=== done in 0.6s

=== python -m src.ingest
machines: 0 new or changed rows
tickets: 0 new or changed rows
shift logs: 0 new rows from 0 files
sensor readings: 0 new events from 0 files
  raw.machines                        44 rows
  raw.maintenance_tickets            769 rows
  raw.shift_logs                  22,768 rows
  raw.sensor_readings            359,475 rows
=== done in 0.3s
```

The reruns were safe; neither triggered a 503.

## 5. Data quality (1.5 pages)

Validation checked 37 rules: zero error failures and two sensor warnings (duplicate deliveries; two readings over 72 hours late). See `reports/validation_sources.json`.

| Source   | Profile                                                                                                                                     |
| -------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| Machines | 44; no profile nulls; install dates 2019-04-01 to 2026-04-01.                                                                               |
| Tickets  | 769; nulls: `failure_at` 620, `closed_at` 2; reported 2026-01-04 to 2026-06-30.                                                         |
| Shifts   | 22,768; downtime blank 208; repair fields blank 19,659; planned 480, run 0-480, produced 0-454, rejected 0-22.                              |
| Sensors  | 359,475; no nulls; vibration 1.216-12.778, temperature 34.94-142.18, load 35.5-100%, RPM 1,182-3,259. Temperature mixes Celsius/Fahrenheit. |

The official `data/bad_batch` is absent, so C6 is pending. A separate synthetic batch missing an event ID was rejected with exit code 1; it is not the official test.

## 6. Client inbox responses (half a page each)

- **Inbox 1:** CSV shifts may become JSON from 2026-05-01. The loader replaces that date; test retained 22,768 unique keys and rerun added none.
- **Inbox 2:** API v2 renames `machine_id`/`reported_at`; loader maps the new names. Test loaded 769 tickets, reran with no additions, and kept v1 support.

## 7. Decisions (half a page)

| Decision                                | Options                     | Why                         | Trade-off                |
| --------------------------------------- | --------------------------- | --------------------------- | ------------------------ |
| Keep raw data; transform in dbt.        | Clean on ingest or in dbt.  | Easier to audit/reload.     | Bad types surface later. |
| Use watermarks/upserts and file ledger. | Full reload or incremental. | Handles updates and reruns. | Depends on stable keys.  |
| Use Parquet for exports.                | CSV, JSON Lines, Parquet.   | Smallest/fastest here.      | Requires an export step. |

## Appendix A - Scorecard (paste scorecard.json or a screenshot)

Saved scorecard (`2026-12-05`): C1-C5 pass, C6 skipped, C7-C13 fail. C1-C6 is not yet complete.

```json
{
  "team": "44",
  "checked_at": "2026-12-05T18:14:31Z",
  "python": "3.12.16",
  "platform": "darwin",
  "passed": 5,
  "failed": 7,
  "skipped": 1,
  "checks": [
    {"id": "C1", "check": "Sources generated for this team", "status": "pass", "detail": "team 44, data until 2026-06-30, inbox events 0"},
    {"id": "C2", "check": "All four sources loaded", "status": "pass", "detail": "raw.machines=44, raw.maintenance_tickets=769, raw.shift_logs=22,768, raw.sensor_readings=359,475"},
    {"id": "C3", "check": "Re-running ingest adds no rows", "status": "pass", "detail": "row counts unchanged after a second run"},
    {"id": "C4", "check": "A data contract per source", "status": "pass", "detail": "4 contracts"},
    {"id": "C5", "check": "Validation passes on your sources", "status": "pass", "detail": "37 rules, 2 warnings, exit code 0"},
    {"id": "C6", "check": "Hidden bad batch rejected", "status": "skip", "detail": "data/bad_batch not released yet"},
    {"id": "C7", "check": "Transformation tests pass", "status": "fail", "detail": "no dbt results yet - run `pipeline.py transform`"},
    {"id": "C8", "check": "Training set has the required columns", "status": "fail", "detail": "features.training_set not found - run `pipeline.py features`"},
    {"id": "C9", "check": "No feature from the future", "status": "fail", "detail": "features.training_set not found - run `pipeline.py features`"},
    {"id": "C10", "check": "Labels match the recorded breakdowns", "status": "fail", "detail": "features.training_set not found - run `pipeline.py features`"},
    {"id": "C11", "check": "Leakage screen (no single feature is too good)", "status": "fail", "detail": "features.training_set not found - run `pipeline.py features`"},
    {"id": "C12", "check": "At least 3 tracked runs with lineage tags", "status": "fail", "detail": "no runs in 'torqueworks-failure'"},
    {"id": "C13", "check": "Champion model set by alias", "status": "fail", "detail": "MlflowException: Registered Model with name=torqueworks-failure-model not found"}
  ]
}
```

## Appendix B - AI-use log (template in docs/ai_use_log.md)

| # | Date       | Member       | Tool    | Task              | Prompt (summary)                                                                                                                  | Accepted as is | Changed or rejected, and why                                                                                                            | How we checked it                                                                                                                         |
| - | ---------- | ------------ | ------- | ----------------- | --------------------------------------------------------------------------------------------------------------------------------- | -------------- | --------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| 1 | 2026-12-05 | Abhay Sharma | Copilot | Source contracts  | Help define maintenance-ticket, shift-log, and sensor-reading contracts from the brief and machines example.                      | Partly         | Reviewed and adjusted the YAML to reflect source formats, freshness, nullable fields, and known changes.                                | Parsed all contract YAML files and verified the four source names and required keys.                                                      |
| 2 | 2026-12-05 | Abhay Sharma | Copilot | Source validation | Help complete and debug `src/validate.py`, including source rules, sensor event IDs, Line C temperature units, and error exits. | Partly         | Reviewed the rules against the brief and generated data; retained raw values and treated expected duplicates/late readings as warnings. | `py_compile`, `python pipeline.py validate`, `python pipeline.py check` (C5), and a synthetic invalid batch confirming exit code 1. |
