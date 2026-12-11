"""Validation: data quality rules for the shift logs and sensor readings.        Owner: data quality engineer

    python pipeline.py validate                 # check what is in raw.* after ingest
    python pipeline.py validate --batch DIR     # check an incoming batch folder BEFORE loading it

Contract with the scorecard (do not change):
  * write reports/validation_sources.json (or reports/validation_<DIR name>.json for --batch) in the format below
  * exit with code 1 when any rule of severity "error" fails, 0 otherwise
  * a --batch folder has the same layout as data/sources: shift_logs/*.csv|*.json and sensor_events/*.jsonl

Report format:
  {"dataset": "...", "checked_at": "...", "passed": true|false,
   "rules": [{"id": "S4", "table": "sensor", "description": "...", "severity": "error"|"warn",
              "failing_rows": 0, "status": "pass"|"fail"|"warn"}, ...]}

Start with the example rule below, then add at least one rule per twist in the brief and per contract rule.
Decide carefully what is an error (stop the pipeline) and what is a warning (fix it downstream).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

from src.common import REPORTS, connect, utcnow


def load_batch(folder: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read a batch folder as TEXT so that type problems stay visible."""
    shift_files = sorted(
        [
            *(folder / "shift_logs").glob("*.csv"),
            *(folder / "shift_logs").glob("*.json"),
        ]
    )
    shift = [
        pd.read_csv(f, dtype=str)
        if f.suffix == ".csv"
        else pd.read_json(f, dtype=str, convert_dates=False)
        for f in shift_files
    ]
    sensor = [
        pd.read_json(f, lines=True, dtype=str, convert_dates=False)
        for f in sorted((folder / "sensor_events").glob("*.jsonl"))
    ]
    return (
        pd.concat(shift, ignore_index=True) if shift else pd.DataFrame(),
        pd.concat(sensor, ignore_index=True) if sensor else pd.DataFrame(),
    )


def load_raw(
    con,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    return (
        con.execute("SELECT * FROM raw.shift_logs").df(),
        con.execute("SELECT * FROM raw.sensor_readings").df(),
        con.execute("SELECT * FROM raw.maintenance_tickets").df(),
        con.execute("SELECT * FROM raw.machines").df(),
    )


def run_rules(
    shift: pd.DataFrame,
    sensor: pd.DataFrame,
    known_machines: set[str],
    tickets: pd.DataFrame,
    machines: pd.DataFrame,
) -> list[dict]:
    rules: list[dict] = []
    utc_re = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)$"

    def is_valid_utc(series: pd.Series) -> pd.Series:
        text = series.astype("string").str.strip()
        return (
            text.str.match(utc_re, na=False)
            & pd.to_datetime(text, utc=True, errors="coerce").notna()
        )

    def rule(rid, table, description, failing_mask, severity="error"):
        n = int(failing_mask.fillna(False).sum())
        rules.append(
            {
                "id": rid,
                "table": table,
                "description": description,
                "severity": severity,
                "failing_rows": n,
                "status": "pass"
                if n == 0
                else ("fail" if severity == "error" else "warn"),
            }
        )

    if len(sensor):
        # event_id present (error)
        rule(
            "sensor_event_id",
            "sensor",
            "event_id is present",
            sensor["event_id"].isna()
            | (sensor["event_id"].astype(str).str.strip() == ""),
        )

        # every reading must name a known machine (error)
        rule(
            "sensor_machine_id",
            "sensor",
            "machine_id is present and in the machine master",
            sensor["machine_id"].isna() | ~sensor["machine_id"].isin(known_machines),
        )

        # duplicate event_id (warn - gateway replays events; dbt deduplicates)
        rule(
            "sensor_duplicate_event",
            "sensor",
            "duplicate event_id deliveries",
            sensor["event_id"].notna() & sensor["event_id"].duplicated(keep=False),
            severity="warn",
        )

        # strict UTC timestamp format (error - catches IST +05:30 or missing Z in bad batch)
        for col_name in ("sensor_ts", "received_ts"):
            rule(
                f"sensor_{col_name}_utc",
                "sensor",
                f"{col_name} is valid UTC ISO-8601",
                ~is_valid_utc(sensor[col_name]),
            )

        # numeric types & valid ranges (error)
        vib = pd.to_numeric(sensor["vibration_rms"], errors="coerce")
        temp = pd.to_numeric(sensor["temperature"], errors="coerce")
        load = pd.to_numeric(sensor["spindle_load_pct"], errors="coerce")
        rpm = pd.to_numeric(sensor["rpm"], errors="coerce")

        rule(
            "sensor_vibration",
            "sensor",
            "vibration_rms is numeric and >= 0",
            vib.isna() | (vib < 0),
        )
        rule(
            "sensor_temperature",
            "sensor",
            "temperature is numeric and >= 0",
            temp.isna() | (temp < 0),
        )
        rule(
            "sensor_spindle_load",
            "sensor",
            "spindle_load_pct is numeric and in [0, 100]",
            load.isna() | ~load.between(0, 100),
        )
        rule(
            "sensor_rpm",
            "sensor",
            "rpm is numeric and >= 0",
            rpm.isna() | (rpm < 0),
        )

        # late arrivals & Line D clock drift (warn - expected operational issues)
        sensor_ts = pd.to_datetime(sensor["sensor_ts"], utc=True, errors="coerce")
        received_ts = pd.to_datetime(sensor["received_ts"], utc=True, errors="coerce")
        lag_hours = (received_ts - sensor_ts).dt.total_seconds() / 3600

        rule(
            "sensor_late_arrival",
            "sensor",
            "reading arrived more than 72h late",
            lag_hours > 72,
            severity="warn",
        )
        rule(
            "sensor_clock_drift",
            "sensor",
            "sensor_ts ahead of received_ts (Line D clock drift)",
            lag_hours < 0,
            severity="warn",
        )

        # Line C temperature unit shift (warn - Fahrenheit readings >= 80 converted in dbt)
        rule(
            "sensor_temp_fahrenheit",
            "sensor",
            "temperature >= 80 (Fahrenheit readings after Line C sensor swap)",
            temp >= 80,
            severity="warn",
        )
    if len(shift):
        # Keys, allowed codes, and grain
        rule(
            "shift_machine_id",
            "shift",
            "machine_id is present and in the machine master",
            shift["machine_id"].isna() | ~shift["machine_id"].isin(known_machines),
        )
        rule(
            "shift_code",
            "shift",
            "shift is A, B, or C",
            ~shift["shift"].isin(["A", "B", "C"]),
        )
        rule(
            "shift_date",
            "shift",
            "shift_date is a parseable date",
            pd.to_datetime(shift["shift_date"], errors="coerce").isna(),
        )
        rule(
            "shift_grain_unique",
            "shift",
            "(machine_id, shift_date, shift) uniquely identifies a row",
            shift.duplicated(subset=["machine_id", "shift_date", "shift"], keep=False),
        )

        # Numeric counts and minutes must be present and >= 0
        planned = pd.to_numeric(shift["planned_minutes"], errors="coerce")
        run_min = pd.to_numeric(shift["run_minutes"], errors="coerce")
        produced = pd.to_numeric(shift["parts_produced"], errors="coerce")
        rejected = pd.to_numeric(shift["parts_rejected"], errors="coerce")

        rule(
            "shift_planned_minutes",
            "shift",
            "planned_minutes is numeric and >= 0",
            planned.isna() | (planned < 0),
        )
        rule(
            "shift_run_minutes",
            "shift",
            "run_minutes is numeric and >= 0",
            run_min.isna() | (run_min < 0),
        )
        rule(
            "shift_parts_produced",
            "shift",
            "parts_produced is numeric and >= 0",
            produced.isna() | (produced < 0),
        )
        rule(
            "shift_parts_rejected",
            "shift",
            "parts_rejected is numeric and >= 0",
            rejected.isna() | (rejected < 0),
        )

        # downtime_minutes — blank is allowed (Known Issue #6), bad text or negative is an error
        dt_text = shift["downtime_minutes"].astype("string").str.strip()
        dt_present = shift["downtime_minutes"].notna() & dt_text.ne("")
        dt_num = pd.to_numeric(shift["downtime_minutes"], errors="coerce")

        rule(
            "shift_downtime_valid",
            "shift",
            "downtime_minutes is blank or numeric >= 0",
            (dt_present & dt_num.isna()) | (dt_num < 0),
        )
        rule(
            "shift_downtime_blank",
            "shift",
            "blank downtime_minutes (known issue #6 — do not coerce to 0)",
            ~dt_present,
            severity="warn",
        )

        # Cross-column arithmetic consistency
        rule(
            "shift_minutes_sum",
            "shift",
            "run_minutes + downtime_minutes == planned_minutes when downtime is present",
            dt_present & dt_num.notna() & ((run_min + dt_num) != planned),
        )
        rule(
            "shift_rejects_le_prod",
            "shift",
            "parts_rejected does not exceed parts_produced",
            rejected > produced,
        )

        # Operator and downtime_reason
        rule(
            "shift_operator_id",
            "shift",
            "operator_id is present",
            shift["operator_id"].isna()
            | (shift["operator_id"].astype(str).str.strip() == ""),
        )
        rule(
            "shift_downtime_reason",
            "shift",
            "downtime_reason uses an allowed value",
            ~shift["downtime_reason"].isin(
                ["none", "planned_maintenance", "breakdown", "material_shortage"]
            ),
        )

        # repair_order_raised_at — blank is allowed, but if present must be valid UTC
        rep_text = shift["repair_order_raised_at"].astype("string").str.strip()
        rep_present = shift["repair_order_raised_at"].notna() & rep_text.ne("")
        rule(
            "shift_repair_ts_utc",
            "shift",
            "repair_order_raised_at is blank or a valid UTC timestamp",
            rep_present & ~is_valid_utc(shift["repair_order_raised_at"]),
        )

    if len(tickets):
        # Maintenance tickets contract rules
        rule(
            "ticket_id_unique",
            "tickets",
            "ticket_id is present and unique",
            tickets["ticket_id"].isna()
            | (tickets["ticket_id"].astype(str).str.strip() == "")
            | tickets["ticket_id"].duplicated(keep=False),
        )
        rule(
            "ticket_machine_id",
            "tickets",
            "machine_id is present and in the machine master",
            tickets["machine_id"].isna() | ~tickets["machine_id"].isin(known_machines),
        )
        rule(
            "ticket_type",
            "tickets",
            "ticket_type uses an allowed value",
            ~tickets["ticket_type"].isin(
                ["breakdown", "preventive", "sensor_replacement", "inspection"]
            ),
        )
        rule(
            "ticket_status",
            "tickets",
            "status is open, in_progress, or closed",
            ~tickets["status"].isin(["open", "in_progress", "closed"]),
        )
        rule(
            "ticket_reported_ts_utc",
            "tickets",
            "reported_at is valid UTC ISO-8601",
            ~is_valid_utc(tickets["reported_at"]),
        )
        rule(
            "ticket_updated_ts_utc",
            "tickets",
            "updated_at is valid UTC ISO-8601",
            ~is_valid_utc(tickets["updated_at"]),
        )
        rule(
            "ticket_update_order",
            "tickets",
            "updated_at >= reported_at",
            pd.to_datetime(tickets["updated_at"], utc=True, errors="coerce")
            < pd.to_datetime(tickets["reported_at"], utc=True, errors="coerce"),
        )
        rule(
            "ticket_failure_ts_utc",
            "tickets",
            "breakdown tickets have a valid UTC failure_at",
            (tickets["ticket_type"] == "breakdown")
            & ~is_valid_utc(tickets["failure_at"]),
        )
        closed_text = tickets["closed_at"].astype("string").str.strip()
        closed_present = tickets["closed_at"].notna() & closed_text.ne("")
        rule(
            "ticket_closed_ts_utc",
            "tickets",
            "closed_at is blank or valid UTC ISO-8601",
            closed_present & ~is_valid_utc(tickets["closed_at"]),
        )

    if len(machines):
        # Machine master contract rules
        rule(
            "machine_id_unique",
            "machines",
            "machine_id is present and unique",
            machines["machine_id"].isna()
            | (machines["machine_id"].astype(str).str.strip() == "")
            | machines["machine_id"].duplicated(keep=False),
        )
        rule(
            "machine_line",
            "machines",
            "line is A, B, C, or D",
            ~machines["line"].isin(["A", "B", "C", "D"]),
        )
        rule(
            "machine_type",
            "machines",
            "machine_type uses an allowed value",
            ~machines["machine_type"].isin(
                ["CNC-Lathe", "CNC-Mill", "Grinder", "Drill"]
            ),
        )
        rule(
            "machine_update_order",
            "machines",
            "updated_at >= created_at",
            pd.to_datetime(machines["updated_at"], utc=True, errors="coerce")
            < pd.to_datetime(machines["created_at"], utc=True, errors="coerce"),
        )

    return rules


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--batch",
        help="folder with shift_logs/ and sensor_events/ to check before loading",
    )
    args = ap.parse_args()
    con = connect(read_only=True)
    known = {
        r[0] for r in con.execute("SELECT machine_id FROM raw.machines").fetchall()
    }
    if args.batch:
        shift, sensor = load_batch(Path(args.batch))
        tickets, machines = pd.DataFrame(), pd.DataFrame()
        name = Path(args.batch).name
    else:
        shift, sensor, tickets, machines = load_raw(con)
        name = "sources"
    con.close()

    rules = run_rules(shift, sensor, known, tickets, machines)
    passed = not any(r["status"] == "fail" for r in rules)
    REPORTS.mkdir(exist_ok=True)
    (REPORTS / f"validation_{name}.json").write_text(
        json.dumps(
            {"dataset": name, "checked_at": utcnow(), "passed": passed, "rules": rules},
            indent=2,
        )
    )
    for r in rules:
        print(
            f"  {r['status'].upper():5s} {r['id']:24s} {r['failing_rows']:>8,}  {r['description']}"
        )
    print("PASSED" if passed else "FAILED", f"-> reports/validation_{name}.json")
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
