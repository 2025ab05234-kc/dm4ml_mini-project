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
    shift_dir = folder / "shift_logs"
    shift_files = sorted([*shift_dir.glob("*.csv"), *shift_dir.glob("*.json")])
    shift_frames = []

    for path in shift_files:
        if path.suffix == ".csv":
            shift_frames.append(pd.read_csv(path, dtype=str))
        else:
            shift_frames.append(
                pd.read_json(path, dtype=str, convert_dates=False)
            )

    shift = (
        pd.concat(shift_frames, ignore_index=True)
        if shift_frames
        else pd.DataFrame()
    )

    sensor_dir = folder / "sensor_events"
    sensor_files = sorted(sensor_dir.glob("*.jsonl"))
    sensor_frames = [
        pd.read_json(path, lines=True, dtype=str, convert_dates=False)
        for path in sensor_files
    ]
    sensor = (
        pd.concat(sensor_frames, ignore_index=True)
        if sensor_frames
        else pd.DataFrame()
    )

    return shift, sensor

def load_raw(con) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    shift = con.execute("SELECT * FROM raw.shift_logs").df()
    sensor = con.execute("SELECT * FROM raw.sensor_readings").df()
    tickets = con.execute("SELECT * FROM raw.maintenance_tickets").df()
    return shift, sensor, tickets

def run_rules(
    shift: pd.DataFrame,
    sensor: pd.DataFrame,
    tickets: pd.DataFrame,
    known_machines: set[str],
    replaced_line_c_machines: set[str],
) -> list[dict]:
    rules: list[dict] = []

    def column(frame: pd.DataFrame, name: str) -> pd.Series:
        if name in frame.columns:
            return frame[name]
        return pd.Series(pd.NA, index=frame.index, dtype="string")

    def rule(rid: str, table: str, description: str, failing_mask: pd.Series,
             severity: str = "error") -> None:
        count = int(failing_mask.fillna(False).sum())
        status = "pass" if count == 0 else ("fail" if severity == "error" else "warn")
        rules.append({
            "id": rid,
            "table": table,
            "description": description,
            "severity": severity,
            "failing_rows": count,
            "status": status,
        })

    if not tickets.empty:
        ticket_id = column(tickets, "ticket_id")
        rule(
            "T_ID",
            "tickets",
            "ticket_id is present and unique",
            ticket_id.isna() | ticket_id.duplicated(keep=False),
        )

        ticket_machine = column(tickets, "machine_id")
        rule(
            "T_MACHINE",
            "tickets",
            "machine_id is present and in the machine master",
            ticket_machine.isna() | ~ticket_machine.isin(known_machines),
        )

        ticket_type = column(tickets, "ticket_type")
        rule(
            "T_TYPE",
            "tickets",
            "ticket_type uses an allowed value",
            ~ticket_type.isin(
                ["breakdown", "preventive", "sensor_replacement", "inspection"]
            ),
        )

        status = column(tickets, "status")
        rule(
            "T_STATUS",
            "tickets",
            "status is open, in_progress, or closed",
            ~status.isin(["open", "in_progress", "closed"]),
        )

        reported_text = column(tickets, "reported_at")
        updated_text = column(tickets, "updated_at")
        reported_at = pd.to_datetime(reported_text, utc=True, errors="coerce")
        updated_at = pd.to_datetime(updated_text, utc=True, errors="coerce")

        rule("T_REPORTED_TS", "tickets", "reported_at is a valid timestamp", reported_at.isna())
        rule("T_UPDATED_TS", "tickets", "updated_at is a valid timestamp", updated_at.isna())
        rule(
            "T_UPDATE_ORDER",
            "tickets",
            "updated_at is not earlier than reported_at",
            updated_at < reported_at,
        )

        failure_text = column(tickets, "failure_at")
        failure_present = failure_text.notna() & failure_text.astype("string").str.strip().ne("")
        failure_at = pd.to_datetime(failure_text, utc=True, errors="coerce")

        rule(
            "T_FAILURE_TS",
            "tickets",
            "breakdown tickets have a valid failure_at timestamp",
            (ticket_type == "breakdown") & failure_at.isna(),
        )

    if not sensor.empty:
        sensor_machine = column(sensor, "machine_id")
        rule(
            "S2",
            "sensor",
            "machine_id is present and in the machine master",
            sensor_machine.isna() | ~sensor_machine.isin(known_machines),
        )

        event_id = column(sensor, "event_id")
        event_id_missing = (
            event_id.isna()
            | event_id.astype("string").str.strip().eq("")
        )
        rule(
            "S1",
            "sensor",
            "event_id is present",
            event_id_missing,
        )

        duplicate_event = event_id.notna() & event_id.duplicated(keep=False)
        rule(
            "S3",
            "sensor",
            "duplicate event_id deliveries are retained in raw and should be deduplicated downstream",
            duplicate_event,
            severity="warn",
        )

        for field in ("sensor_ts", "received_ts"):
            parsed = pd.to_datetime(column(sensor, field), utc=True, errors="coerce")
            rule(
                f"S_{field.upper()}",
                "sensor",
                f"{field} is a parseable timestamp",
                parsed.isna(),
            )

        numeric = {}
        for field in ("vibration_rms", "temperature", "spindle_load_pct", "rpm"):
            numeric[field] = pd.to_numeric(column(sensor, field), errors="coerce")
            rule(
                f"S_{field.upper()}_NUMERIC",
                "sensor",
                f"{field} is numeric",
                numeric[field].isna(),
            )

        rule(
            "S_VIBRATION_RANGE",
            "sensor",
            "vibration_rms is non-negative",
            numeric["vibration_rms"] < 0,
        )
        rule(
            "S_TEMPERATURE_RANGE",
            "sensor",
            "temperature is non-negative",
            numeric["temperature"] < 0,
        )
        rule(
            "S_LOAD_RANGE",
            "sensor",
            "spindle_load_pct is between 0 and 100",
            ~numeric["spindle_load_pct"].between(0, 100),
        )
        rule(
            "S_RPM_RANGE",
            "sensor",
            "rpm is non-negative",
            numeric["rpm"] < 0,
        )

        sensor_ts = pd.to_datetime(column(sensor, "sensor_ts"), utc=True, errors="coerce")
        received_ts = pd.to_datetime(column(sensor, "received_ts"), utc=True, errors="coerce")
        late_by = received_ts - sensor_ts
        rule(
            "S_LATE",
            "sensor",
            "readings arriving more than 72 hours after sensor_ts need investigation",
            late_by.dt.total_seconds() > 72 * 60 * 60,
            severity="warn",
        )

        replaced_line_c = sensor_machine.isin(replaced_line_c_machines)
        cutover = pd.Timestamp("2026-03-15T12:00:00Z")
        temperature = numeric["temperature"]

        wrong_temperature_unit = (
            replaced_line_c
            & (sensor_ts < cutover)
            & (temperature >= 80)
        ) | (
            replaced_line_c
            & (sensor_ts >= cutover)
            & (temperature < 80)
        )
        rule(
            "S_LINE_C_TEMP_UNIT",
            "sensor",
            "replaced Line C sensors use Celsius before cutover and Fahrenheit after",
            wrong_temperature_unit,
        )

    if not shift.empty:
        shift_machine = column(shift, "machine_id")
        rule(
            "H_MACHINE",
            "shift",
            "machine_id is present and in the machine master",
            shift_machine.isna() | ~shift_machine.isin(known_machines),
        )

        shift_code = column(shift, "shift")
        rule(
            "H_SHIFT",
            "shift",
            "shift is A, B, or C",
            ~shift_code.isin(["A", "B", "C"]),
        )

        shift_date = pd.to_datetime(column(shift, "shift_date"), errors="coerce")
        rule(
            "H_DATE",
            "shift",
            "shift_date is a parseable date",
            shift_date.isna(),
        )

        shift_key = pd.DataFrame({
            "machine_id": shift_machine,
            "shift_date": column(shift, "shift_date"),
            "shift": shift_code,
        })
        duplicate_key = shift_key.duplicated(
            subset=["machine_id", "shift_date", "shift"],
            keep=False,
        )
        rule(
            "H_DUPLICATE",
            "shift",
            "machine_id, shift_date, and shift uniquely identify a row",
            duplicate_key,
        )

        numeric = {}
        for field in ("planned_minutes", "run_minutes", "parts_produced", "parts_rejected"):
            numeric[field] = pd.to_numeric(column(shift, field), errors="coerce")
            rule(
                f"H_{field.upper()}",
                "shift",
                f"{field} is present, numeric, and non-negative",
                numeric[field].isna() | (numeric[field] < 0),
            )

        downtime_text = column(shift, "downtime_minutes")
        downtime = pd.to_numeric(downtime_text, errors="coerce")
        downtime_present = downtime_text.notna() & downtime_text.astype("string").str.strip().ne("")
        rule(
            "H_DOWNTIME",
            "shift",
            "downtime_minutes is blank or a non-negative number",
            (downtime_present & downtime.isna()) | (downtime < 0),
        )

        rule(
            "H_REJECTS",
            "shift",
            "parts_rejected does not exceed parts_produced",
            numeric["parts_rejected"] > numeric["parts_produced"],
        )

        run_and_downtime = numeric["run_minutes"] + downtime
        rule(
            "H_MINUTES",
            "shift",
            "run_minutes plus present downtime_minutes equals planned_minutes",
            downtime.notna() & (run_and_downtime != numeric["planned_minutes"]),
        )

        operator_id = column(shift, "operator_id")
        rule(
            "H_OPERATOR",
            "shift",
            "operator_id is present",
            operator_id.isna() | operator_id.astype("string").str.strip().eq(""),
        )

        downtime_reason = column(shift, "downtime_reason")
        rule(
            "H_DOWNTIME_REASON",
            "shift",
            "downtime_reason uses an allowed value",
            ~downtime_reason.isin(
                ["none", "planned_maintenance", "breakdown", "material_shortage"]
            ),
        )

        repair_text = column(shift, "repair_order_raised_at")
        repair_present = repair_text.notna() & repair_text.astype("string").str.strip().ne("")
        repair_at = pd.to_datetime(repair_text, utc=True, errors="coerce")
        rule(
            "H_REPAIR_TS",
            "shift",
            "repair_order_raised_at is blank or a valid timestamp",
            repair_present & repair_at.isna(),
        )

    return rules


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch", help="folder with shift_logs/ and sensor_events/ to check before loading")
    args = ap.parse_args()
    con = connect(read_only=True)
    machine_rows = con.execute(
        "SELECT machine_id, line, temp_sensor_model FROM raw.machines"
    ).fetchall()
    known = {row[0] for row in machine_rows}
    replaced_line_c_machines = {
        machine_id
        for machine_id, line, sensor_model in machine_rows
        if line == "C" and sensor_model == "TX-200"
    }
    if args.batch:
        shift, sensor = load_batch(Path(args.batch))
        tickets = pd.DataFrame()
        name = Path(args.batch).name
    else:
        shift, sensor, tickets = load_raw(con)
        name = "sources"
    con.close()

    rules = run_rules(
        shift,
        sensor,
        tickets,
        known,
        replaced_line_c_machines,
    )
    passed = not any(r["status"] == "fail" for r in rules)
    REPORTS.mkdir(exist_ok=True)
    (REPORTS / f"validation_{name}.json").write_text(json.dumps(
        dict(dataset=name, checked_at=utcnow(), passed=passed, rules=rules), indent=2))
    for r in rules:
        print(f"  {r['status'].upper():5s} {r['id']:20s} {r['failing_rows']:>8,}  {r['description']}")
    print("PASSED" if passed else "FAILED", f"-> reports/validation_{name}.json")
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
