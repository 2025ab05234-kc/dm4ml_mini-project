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

import sqlite3

import pandas as pd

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
# 2. Maintenance tickets (REST API)  -  TODO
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
    raise NotImplementedError("ingest_tickets")


# ----------------------------------------------------------------------------------------------------------------
# 3. Shift logs (one file per day)  -  TODO
# ----------------------------------------------------------------------------------------------------------------
def ingest_shift_logs(con) -> None:
    """Load data/sources/shift_logs/* into raw.shift_logs.

    Hints: remember which files you have already loaded (a small raw._ingested_files table works well),
    keep the file name in a _source_file column, and load columns as text in raw.
    """
    raise NotImplementedError("ingest_shift_logs")


# ----------------------------------------------------------------------------------------------------------------
# 4. Sensor readings (JSON lines, grouped by arrival date)  -  TODO
# ----------------------------------------------------------------------------------------------------------------
def ingest_sensor_readings(con) -> None:
    """Load data/sources/sensor_events/*.jsonl into raw.sensor_readings.

    Hints: DuckDB reads JSON lines directly - read_json('<file>', format='newline_delimited').
    Files can arrive with readings from earlier days, and the same event_id can arrive twice: keep both in raw,
    deduplicate in staging.
    """
    raise NotImplementedError("ingest_sensor_readings")


def main() -> None:
    con = connect()
    ensure_schema(con)
    ingest_machines(con)
    ingest_tickets(con)
    ingest_shift_logs(con)
    ingest_sensor_readings(con)
    for t in ["raw.machines", "raw.maintenance_tickets", "raw.shift_logs", "raw.sensor_readings"]:
        print(f"  {t:28s} {con.execute(f'SELECT count(*) FROM {t}').fetchone()[0]:>9,} rows")
    con.close()


if __name__ == "__main__":
    main()
