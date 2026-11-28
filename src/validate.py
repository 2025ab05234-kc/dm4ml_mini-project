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
    shift = [pd.read_csv(f, dtype=str) for f in sorted((folder / "shift_logs").glob("*.csv"))]
    # TODO: the shift logs may also arrive as .json files (see client inbox 1)
    sensor = [pd.read_json(f, lines=True, dtype=False).astype("string")
              for f in sorted((folder / "sensor_events").glob("*.jsonl"))]
    return (pd.concat(shift) if shift else pd.DataFrame(), pd.concat(sensor) if sensor else pd.DataFrame())


def load_raw(con) -> tuple[pd.DataFrame, pd.DataFrame]:
    return (con.execute("SELECT * FROM raw.shift_logs").df(), con.execute("SELECT * FROM raw.sensor_readings").df())


def run_rules(shift: pd.DataFrame, sensor: pd.DataFrame, known_machines: set[str]) -> list[dict]:
    rules: list[dict] = []

    def rule(rid, table, description, failing_mask, severity="error"):
        n = int(failing_mask.sum())
        rules.append(dict(id=rid, table=table, description=description, severity=severity, failing_rows=n,
                          status="pass" if n == 0 else ("fail" if severity == "error" else "warn")))

    if len(sensor):
        # Example rule (keep it): every reading must name a known machine
        rule("S2", "sensor", "machine_id is present and in the machine master",
             sensor["machine_id"].isna() | ~sensor["machine_id"].isin(known_machines))
        # TODO: numeric types, value ranges, UTC timestamp format, duplicates, clock drift, unit changes ...
    if len(shift):
        # TODO: shift codes, minutes add up, rejects <= produced, missing values ...
        pass
    return rules


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch", help="folder with shift_logs/ and sensor_events/ to check before loading")
    args = ap.parse_args()
    con = connect(read_only=True)
    known = {r[0] for r in con.execute("SELECT machine_id FROM raw.machines").fetchall()}
    if args.batch:
        shift, sensor = load_batch(Path(args.batch))
        name = Path(args.batch).name
    else:
        shift, sensor = load_raw(con)
        name = "sources"
    con.close()

    rules = run_rules(shift, sensor, known)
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
