"""Ingestion: load the four TorqueWorks sources into DuckDB tables raw.machines, raw.maintenance_tickets,
raw.shift_logs and raw.sensor_readings.            Owner: data engineer

Requirements (see the brief, section 4):
  * incremental - each run loads only what is new or changed since the last run
  * idempotent  - running it twice in a row adds no rows (scorecard check C3)
  * raw means raw - keep values as delivered; cleaning happens in dbt staging models

`ingest_machines` is a complete worked example. Use the same pattern (state table + upsert) for the others.
Run with:  python pipeline.py ingest
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import time

import pandas as pd
import requests

from src.common import API_URL, ROOT, SOURCES, connect, utcnow  # noqa: F401  (API_URL and ROOT are for you)


def ensure_schema(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    # one row per source: the high-water mark reached by the last successful load
    con.execute("""CREATE TABLE IF NOT EXISTS raw._ingest_state (
                       source VARCHAR PRIMARY KEY, watermark VARCHAR, updated_at VARCHAR)""")


def get_watermark(con, source: str) -> str | None:
    row = con.execute("SELECT watermark FROM raw._ingest_state WHERE source = ?", [source]).fetchone()
    return row[0] if row else None


def set_watermark(con, source: str, value: str) -> None:
    con.execute("INSERT OR REPLACE INTO raw._ingest_state VALUES (?, ?, ?)", [source, value, utcnow()])


# ----------------------------------------------------------------------------------------------------------------
# 1. Machine master (SQLite)  -  WORKED EXAMPLE: watermark on updated_at + upsert on the primary key
# ----------------------------------------------------------------------------------------------------------------
def ingest_machines(con) -> None:
    since = get_watermark(con, "machines") or "1900-01-01T00:00:00Z"
    with sqlite3.connect(SOURCES / "plant.sqlite") as src:
        df = pd.read_sql_query("SELECT * FROM machines WHERE updated_at > ? ORDER BY updated_at",
                               src, params=[since])
    con.execute("""CREATE TABLE IF NOT EXISTS raw.machines (
        machine_id VARCHAR PRIMARY KEY, line VARCHAR, machine_type VARCHAR, model VARCHAR, install_date VARCHAR,
        criticality VARCHAR, temp_sensor_model VARCHAR, created_at VARCHAR, updated_at VARCHAR,
        _ingested_at VARCHAR)""")
    if len(df):
        df["_ingested_at"] = utcnow()
        con.register("incoming", df)
        con.execute("INSERT OR REPLACE INTO raw.machines SELECT * FROM incoming")   # upsert by machine_id
        con.unregister("incoming")
        set_watermark(con, "machines", df["updated_at"].max())
    print(f"machines: {len(df)} new or changed rows")


# ----------------------------------------------------------------------------------------------------------------
# 2. Maintenance tickets (REST API)
# ----------------------------------------------------------------------------------------------------------------
def ingest_tickets(con) -> None:
    """Load tickets from GET {API_URL}/tickets into raw.maintenance_tickets (one row per ticket_id).

    Hints:
      * the API must be running: `python pipeline.py api` in a second terminal, or start it from code with
        `from generator.mockapi import serve_in_background; srv = serve_in_background(ROOT)` ... `srv.shutdown()`
      * page through results with page / page_size (max 200) until next_page is null
      * pass updated_since = your watermark; read the watermark ONCE at the start of the run
      * the API sometimes answers HTTP 503: retry with a short back-off
      * a ticket can change (open -> in_progress -> closed): upsert on ticket_id
    """
    since = get_watermark(con, "tickets") or "1900-01-01T00:00:00Z"
    page = 1
    page_size = 200
    records = []
    api_version = None

    while True:
        params = {
            "updated_since": since,
            "page": page,
            "page_size": page_size,
        }
        for attempt in range(5):
            response = requests.get(f"{API_URL}/tickets", params=params, timeout=30)
            if response.status_code != 503:
                response.raise_for_status()
                break
            if attempt == 4:
                response.raise_for_status()
            time.sleep(0.5 * (2 ** attempt))

        payload = response.json()
        page_api_version = payload.get("api_version")
        if page_api_version not in (1, 2):
            raise ValueError(f"Unsupported maintenance API version: {page_api_version!r}")
        if api_version is None:
            api_version = page_api_version
        elif page_api_version != api_version:
            raise ValueError("Maintenance API version changed during pagination")

        page_records = payload.get("data")
        if not isinstance(page_records, list):
            raise ValueError("Maintenance API response must contain a data list")
        renamed_fields = (
            {"asset_id": "machine_id", "reported_ts": "reported_at"}
            if api_version == 2
            else {}
        )
        required_fields = {
            "ticket_id", "machine_id", "ticket_type", "reported_at",
            "failure_at", "status", "closed_at", "technician", "notes",
            "updated_at",
        }
        for record in page_records:
            normalized = dict(record)
            for source_field, target_field in renamed_fields.items():
                if source_field not in normalized:
                    raise ValueError(
                        f"Maintenance API v2 ticket is missing {source_field!r}"
                    )
                normalized[target_field] = normalized.pop(source_field)
            missing_fields = required_fields - normalized.keys()
            if missing_fields:
                raise ValueError(
                    "Maintenance API ticket is missing required fields: "
                    + ", ".join(sorted(missing_fields))
                )
            records.append(normalized)
        next_page = payload["next_page"]
        if next_page is None:
            break
        page = next_page

    con.execute("""CREATE TABLE IF NOT EXISTS raw.maintenance_tickets (
        ticket_id VARCHAR PRIMARY KEY,
        machine_id VARCHAR,
        ticket_type VARCHAR,
        reported_at VARCHAR,
        failure_at VARCHAR,
        status VARCHAR,
        closed_at VARCHAR,
        technician VARCHAR,
        notes VARCHAR,
        updated_at VARCHAR,
        _ingested_at VARCHAR
    )""")

    if records:
        df = pd.DataFrame.from_records(records)
        df["_ingested_at"] = utcnow()
        con.register("incoming_tickets", df)
        con.execute("""
            INSERT OR REPLACE INTO raw.maintenance_tickets (
                ticket_id, machine_id, ticket_type, reported_at, failure_at,
                status, closed_at, technician, notes, updated_at, _ingested_at
            )
            SELECT ticket_id, machine_id, ticket_type, reported_at, failure_at,
                    status, closed_at, technician, notes, updated_at, _ingested_at
            FROM incoming_tickets
        """)
        con.unregister("incoming_tickets")
        set_watermark(con, "tickets", df["updated_at"].max())
    print(f"tickets: {len(records)} new or changed rows")

# ----------------------------------------------------------------------------------------------------------------
# 3. Shift logs (one file per day)
# ----------------------------------------------------------------------------------------------------------------
def ingest_shift_logs(con) -> None:
    """Load data/sources/shift_logs/* into raw.shift_logs.

    Hints: remember which files you have already loaded (a small raw._ingested_files table works well),
    keep the file name in a _source_file column, and load columns as text in raw.
    """
    folder = SOURCES / "shift_logs"

    con.execute("""CREATE TABLE IF NOT EXISTS raw.shift_logs (
        shift_date VARCHAR,
        shift VARCHAR,
        machine_id VARCHAR,
        operator_id VARCHAR,
        planned_minutes VARCHAR,
        run_minutes VARCHAR,
        downtime_minutes VARCHAR,
        downtime_reason VARCHAR,
        parts_produced VARCHAR,
        parts_rejected VARCHAR,
        repair_order_ref VARCHAR,
        repair_order_raised_at VARCHAR,
        _source_file VARCHAR,
        _ingested_at VARCHAR
    )""")

    con.execute("""CREATE TABLE IF NOT EXISTS raw._ingested_files (
        source VARCHAR,
        source_file VARCHAR,
        ingested_at VARCHAR,
        PRIMARY KEY (source, source_file)
    )""")

    processed = {
        row[0]
        for row in con.execute(
            "SELECT source_file FROM raw._ingested_files WHERE source = ?",
            ["shift_logs"],
        ).fetchall()
    }

    files = sorted([*folder.glob("*.csv"), *folder.glob("*.json")])
    new_rows = 0
    new_files = 0

    for path in files:
        if path.name in processed:
            continue

        if path.suffix == ".csv":
            df = pd.read_csv(path, dtype=str)
        else:
            # keep JSON null as NULL (pd.read_json(dtype=str) turns null into 'None'/'nan' and 17 into '17.0')
            with open(path, encoding="utf-8") as fh:
                records = json.load(fh)
            df = pd.DataFrame(
                [{k: (None if v is None else str(v)) for k, v in r.items()} for r in records],
                dtype=object,
            )

        df["_source_file"] = path.name
        df["_ingested_at"] = utcnow()
        con.register("incoming_shift_logs", df)
        con.execute("BEGIN TRANSACTION")
        try:
            # Replace prior rows for this date when the source changes file format.
            con.execute("""
                DELETE FROM raw.shift_logs
                WHERE shift_date IN (
                    SELECT DISTINCT shift_date
                    FROM incoming_shift_logs
                    WHERE shift_date IS NOT NULL
                )
            """)
            con.execute("""
                INSERT INTO raw.shift_logs (
                    shift_date, shift, machine_id, operator_id, planned_minutes,
                    run_minutes, downtime_minutes, downtime_reason, parts_produced,
                    parts_rejected, repair_order_ref, repair_order_raised_at,
                    _source_file, _ingested_at
                )
                SELECT shift_date, shift, machine_id, operator_id, planned_minutes,
                       run_minutes, downtime_minutes, downtime_reason, parts_produced,
                       parts_rejected, repair_order_ref, repair_order_raised_at,
                       _source_file, _ingested_at
                FROM incoming_shift_logs
            """)
            con.execute(
                "INSERT INTO raw._ingested_files VALUES (?, ?, ?)",
                ["shift_logs", path.name, utcnow()],
            )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        finally:
            con.unregister("incoming_shift_logs")

        new_rows += len(df)
        new_files += 1
    print(f"shift logs: {new_rows} new rows from {new_files} files")


# ----------------------------------------------------------------------------------------------------------------
# 4. Sensor readings (JSON lines, grouped by arrival date)
# ----------------------------------------------------------------------------------------------------------------
def ingest_sensor_readings(con) -> None:
    """Load data/sources/sensor_events/*.jsonl into raw.sensor_readings.

    Hints: DuckDB reads JSON lines directly - read_json('<file>', format='newline_delimited').
    Files can arrive with readings from earlier days, and the same event_id can arrive twice: keep both in raw,
    deduplicate in staging.
    """
    folder = SOURCES / "sensor_events"

    con.execute("""CREATE TABLE IF NOT EXISTS raw.sensor_readings (
        event_id VARCHAR,
        machine_id VARCHAR,
        sensor_ts VARCHAR,
        received_ts VARCHAR,
        vibration_rms VARCHAR,
        temperature VARCHAR,
        spindle_load_pct VARCHAR,
        rpm VARCHAR,
        _source_file VARCHAR,
        _ingested_at VARCHAR
    )""")

    con.execute("""CREATE TABLE IF NOT EXISTS raw._ingested_files (
        source VARCHAR,
        source_file VARCHAR,
        ingested_at VARCHAR,
        PRIMARY KEY (source, source_file)
    )""")

    processed = {
        row[0]
        for row in con.execute(
            "SELECT source_file FROM raw._ingested_files WHERE source = ?",
            ["sensor_readings"],
        ).fetchall()
    }

    files = sorted(folder.glob("*.jsonl"))
    new_events = 0
    new_files = 0

    for path in files:
        if path.name in processed:
            continue

        df = pd.read_json(path, lines=True, dtype=str, convert_dates=False)
        df["_source_file"] = path.name
        df["_ingested_at"] = utcnow()

        con.register("incoming_sensor_readings", df)
        con.execute("""
            INSERT INTO raw.sensor_readings (
                event_id, machine_id, sensor_ts, received_ts, vibration_rms,
                temperature, spindle_load_pct, rpm, _source_file, _ingested_at
            )
            SELECT event_id, machine_id, sensor_ts, received_ts, vibration_rms,
                   temperature, spindle_load_pct, rpm, _source_file, _ingested_at
            FROM incoming_sensor_readings
        """)
        con.unregister("incoming_sensor_readings")

        con.execute(
            "INSERT INTO raw._ingested_files VALUES (?, ?, ?)",
            ["sensor_readings", path.name, utcnow()],
        )
        new_events += len(df)
        new_files += 1

    print(f"sensor readings: {new_events} new events from {new_files} files")


def ensure_api():
    """Start the mock maintenance API in the background if nothing is listening yet (needed on CI)."""
    try:
        requests.get(f"{API_URL}/health", timeout=2)
        return None   # already running, e.g. `python pipeline.py api` in another terminal
    except requests.RequestException:
        from generator.mockapi import serve_in_background
        return serve_in_background(ROOT)

    
def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest TorqueWorks source data.")
    parser.add_argument(
        "source",
        nargs="?",
        choices=("all", "machines", "tickets", "shift_logs", "sensor_readings"),
        default="all",
    )
    args = parser.parse_args()

    con = connect()
    ensure_schema(con)
    api = ensure_api() if args.source in ("all", "tickets") else None

    if args.source == "tickets":
        ingest_tickets(con)
        count = con.execute("SELECT count(*) FROM raw.maintenance_tickets").fetchone()[0]
        print(f"raw.maintenance_tickets: {count:,} rows")
    elif args.source == "machines":
        ingest_machines(con)
    elif args.source == "shift_logs":
        ingest_shift_logs(con)
        count = con.execute("SELECT count(*) FROM raw.shift_logs").fetchone()[0]
        print(f"raw.shift_logs: {count:,} rows")
    elif args.source == "sensor_readings":
        ingest_sensor_readings(con)
        count = con.execute("SELECT count(*) FROM raw.sensor_readings").fetchone()[0]
        print(f"raw.sensor_readings: {count:,} rows")
    else:
        ingest_machines(con)
        ingest_tickets(con)
        ingest_shift_logs(con)
        ingest_sensor_readings(con)
        for table in [
            "raw.machines",
            "raw.maintenance_tickets",
            "raw.shift_logs",
            "raw.sensor_readings",
        ]:
            count = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            print(f"  {table:28s} {count:>9,} rows")

    if api is not None:
        api.shutdown()
        api.server_close()
    con.close()


if __name__ == "__main__":
    main()
