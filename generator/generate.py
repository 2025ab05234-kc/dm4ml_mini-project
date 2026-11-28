"""Write the four TorqueWorks source systems for one team.

    python pipeline.py generate                      # uses TEAM_ID from team.toml
    python pipeline.py generate --until 2026-04-30   # only data known by that date
    python pipeline.py generate --inbox 2            # apply client-inbox events 1 and 2

Outputs (under data/sources/):
    plant.sqlite                 machine master table `machines`        (database)
    api/tickets.json             served by the mock maintenance API      (REST, JSON)
    shift_logs/shift_<date>.csv  one file per production day             (files)
    sensor_events/events_<date>.jsonl  readings grouped by arrival date  (event stream replay)
    _manifest.json               what was generated, for your records
"""
from __future__ import annotations

import json
import shutil
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from .sim import (END, LATE_FROM, LATE_LINE, LATE_TO, MACHINE_TYPES, N_STEPS, SENSOR_SWAP_AT, START, STEP, UTC,
                  simulate, team_seed)

INBOX_FORMAT_SWITCH = datetime(2026, 5, 1, tzinfo=UTC)


def iso(t) -> str | None:
    if t is None or (isinstance(t, float) and np.isnan(t)) or t is pd.NaT:
        return None
    return pd.Timestamp(t).tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")


def generate(team: str, out: Path, until: str | None = None, inbox: int = 0) -> dict:
    until_ts = END if not until else datetime.fromisoformat(until).replace(tzinfo=UTC) + timedelta(days=1)
    until_ts = min(until_ts, END)
    sim = simulate(team)
    rng = np.random.default_rng(team_seed(team) + 7)
    machines = sim["machines"]
    mby = {m.machine_id: m for m in machines}

    if out.exists():
        shutil.rmtree(out)
    (out / "api").mkdir(parents=True)
    (out / "shift_logs").mkdir()
    (out / "sensor_events").mkdir()

    # ---------------------------------------------------------------- maintenance tickets (full history first)
    tickets = []
    for b in sim["breakdowns"]:
        rep = b["failure_at"] + timedelta(minutes=int(rng.integers(5, 121)))
        tickets.append(dict(machine_id=b["machine_id"], ticket_type="breakdown", reported_at=rep,
                            failure_at=b["failure_at"], started=rep + timedelta(minutes=int(rng.integers(10, 61))),
                            closed=b["repair_end"], notes=f"Breakdown: {b['cause']}. Machine stopped by operator.",
                            _b=b))
    for p in sim["preventives"]:
        tickets.append(dict(machine_id=p["machine_id"], ticket_type="preventive",
                            reported_at=p["start"] - timedelta(days=2), failure_at=None, started=p["start"],
                            closed=p["end"], notes="Planned preventive maintenance: lubrication, filters, alignment."))
    for m in machines:
        if m.line == "C" and m.created_at < SENSOR_SWAP_AT:
            tickets.append(dict(machine_id=m.machine_id, ticket_type="sensor_replacement",
                                reported_at=SENSOR_SWAP_AT - timedelta(days=1), failure_at=None,
                                started=SENSOR_SWAP_AT, closed=SENSOR_SWAP_AT + timedelta(hours=2),
                                notes="Temperature sensor TX-100 replaced with TX-200 (vendor default output: degrees F)."))
        t = max(m.created_at, START) + timedelta(days=float(rng.uniform(3, 20)))
        while t < END:
            tickets.append(dict(machine_id=m.machine_id, ticket_type="inspection", reported_at=t, failure_at=None,
                                started=t + timedelta(minutes=30), closed=t + timedelta(hours=float(rng.uniform(1, 4))),
                                notes=str(rng.choice(["Routine inspection - OK.", "Minor coolant drip observed.",
                                                      "Chip conveyor cleaned.", "Guard sensor re-aligned."]))))
            t += timedelta(days=float(rng.uniform(15, 25)))
    tickets.sort(key=lambda r: (r["reported_at"], r["machine_id"]))
    for n, tk in enumerate(tickets, 1):
        tk["ticket_id"] = f"T{n:05d}"
        tk["technician"] = f"TEC{int(rng.integers(10, 34))}"

    # ---------------------------------------------------------------- 1. machine master -> SQLite
    con = sqlite3.connect(out / "plant.sqlite")
    con.execute("""CREATE TABLE machines (machine_id TEXT PRIMARY KEY, line TEXT, machine_type TEXT, model TEXT,
                   install_date TEXT, criticality TEXT, temp_sensor_model TEXT, created_at TEXT, updated_at TEXT)""")
    for m in machines:
        if m.created_at >= until_ts:
            continue
        swapped = m.line == "C" and m.created_at < SENSOR_SWAP_AT <= until_ts - timedelta(seconds=1)
        con.execute("INSERT INTO machines VALUES (?,?,?,?,?,?,?,?,?)", (
            m.machine_id, m.line, m.machine_type, m.model, m.install_date, m.criticality,
            "TX-200" if swapped else "TX-100", iso(m.created_at), iso(SENSOR_SWAP_AT if swapped else m.created_at)))
    con.commit()
    con.close()

    # ---------------------------------------------------------------- 2. maintenance API payload (as known at `until`)
    api_rows = []
    for tk in tickets:
        if tk["reported_at"] >= until_ts:
            continue
        status, updated = "open", tk["reported_at"]
        if tk["started"] < until_ts:
            status, updated = "in_progress", tk["started"]
        if tk["closed"] < until_ts:
            status, updated = "closed", tk["closed"]
        row = dict(ticket_id=tk["ticket_id"], machine_id=tk["machine_id"], ticket_type=tk["ticket_type"],
                   reported_at=iso(tk["reported_at"]), failure_at=iso(tk["failure_at"]), status=status,
                   closed_at=iso(tk["closed"]) if status == "closed" else None, technician=tk["technician"],
                   notes=tk["notes"], updated_at=iso(updated))
        if inbox >= 2:   # client inbox 2: maintenance system upgraded to API v2 (renamed fields)
            row["asset_id"] = row.pop("machine_id")
            row["reported_ts"] = row.pop("reported_at")
        api_rows.append(row)
    (out / "api" / "tickets.json").write_text(json.dumps(
        {"api_version": 2 if inbox >= 2 else 1, "tickets": api_rows}, indent=0))

    # ---------------------------------------------------------------- 3. shift logs -> one file per day
    grid = {m.machine_id: np.full(N_STEPS, -1, dtype=np.int8) for m in machines}
    for m in machines:
        first = 0 if m.created_at <= START else int((m.created_at - START) / STEP)
        grid[m.machine_id][first:] = 0
    for mid, i, kind in sim["down"]:
        grid[mid][i] = 1 if kind == "planned_maintenance" else 2
    by_machine_fail = {}
    for tk in tickets:
        if tk["ticket_type"] == "breakdown":
            by_machine_fail.setdefault(tk["machine_id"], []).append(tk)
    rows = []
    n_shifts = (N_STEPS - 12) // 16
    for m in machines:
        ppm = MACHINE_TYPES[m.machine_type][2]
        g = grid[m.machine_id]
        fails = by_machine_fail.get(m.machine_id, [])
        for s in range(n_shifts):
            a, b = 12 + 16 * s, 28 + 16 * s
            seg = g[a:b]
            if (seg < 0).any():
                continue
            start = START + a * STEP
            end = START + b * STEP
            down = int((seg > 0).sum()) * 30
            reason = "breakdown" if (seg == 2).any() else ("planned_maintenance" if (seg == 1).any() else "none")
            if reason == "none" and rng.random() < 0.08:
                down, reason = int(rng.integers(10, 46)), "material_shortage"
            run = 480 - down
            soon = any(timedelta(0) <= f["failure_at"] - start <= timedelta(days=3) for f in fails)
            parts = int(round(run * ppm * rng.uniform(0.85, 1.05)))
            rej = int(rng.binomial(parts, 0.035 if soon else 0.012)) if parts else 0
            ref, raised = None, None
            for f in fails:   # maintenance later tags the week of shifts before a breakdown with its repair order
                if timedelta(0) < f["failure_at"] - start <= timedelta(days=7):
                    r = f["failure_at"] + timedelta(hours=float(rng.uniform(2, 10)))
                    if r < until_ts:
                        ref, raised = "RO-" + f["ticket_id"][1:], iso(r)
            rows.append(dict(shift_date=start.date().isoformat(), shift={6: "A", 14: "B", 22: "C"}[start.hour],
                             machine_id=m.machine_id, operator_id=f"OP{int(rng.integers(100, 160))}",
                             planned_minutes=480, run_minutes=run,
                             downtime_minutes=None if rng.random() < 0.01 else down, downtime_reason=reason,
                             parts_produced=parts, parts_rejected=rej, repair_order_ref=ref,
                             repair_order_raised_at=raised, _end=end))
    shifts = pd.DataFrame(rows)
    shifts = shifts[shifts.pop("_end") <= pd.Timestamp(until_ts)]
    shifts["downtime_minutes"] = shifts["downtime_minutes"].astype("Int64")
    for day, part in shifts.groupby("shift_date", sort=True):
        part = part.sort_values(["shift", "machine_id"])
        if inbox >= 1 and day >= INBOX_FORMAT_SWITCH.date().isoformat():   # client inbox 1: MES now exports JSON
            part.to_json(out / "shift_logs" / f"shift_{day}.json", orient="records", indent=1)
        else:
            part.to_csv(out / "shift_logs" / f"shift_{day}.csv", index=False)

    # ---------------------------------------------------------------- 4. sensor readings -> JSONL by arrival date
    r = pd.DataFrame(sim["readings"], columns=["machine_id", "step", "vibration_rms", "temperature",
                                                "spindle_load_pct", "rpm"])
    true_ts = pd.Timestamp(START) + pd.to_timedelta(r["step"] * 30, unit="m") \
        + pd.to_timedelta(rng.integers(0, 120, len(r)), unit="s")
    line = r["machine_id"].map(lambda x: mby[x].line)
    drift = r["machine_id"].map(lambda x: mby[x].drift_s_per_day)
    days = (true_ts - pd.Timestamp(START)).dt.total_seconds() / 86400
    r["sensor_ts"] = true_ts + pd.to_timedelta((drift * days).round(), unit="s")   # line D clocks drift ahead
    lag = rng.uniform(2, 60, len(r))
    late = rng.random(len(r)) < 0.04
    lag[late] = rng.uniform(86400, 3 * 86400, late.sum())                           # 4% arrive 1-3 days late
    r["received_ts"] = true_ts + pd.to_timedelta(lag.round(), unit="s")
    swapped = r["machine_id"].map(lambda x: mby[x].line == "C" and mby[x].created_at < SENSOR_SWAP_AT)
    f_mask = swapped & (true_ts >= pd.Timestamp(SENSOR_SWAP_AT + timedelta(hours=2)))   # after the swap job closes
    r.loc[f_mask, "temperature"] = (r.loc[f_mask, "temperature"] * 9 / 5 + 32).round(2)
    r["event_id"] = [f"{x:016x}" for x in rng.integers(0, 2 ** 63, len(r))]
    dup = r[rng.random(len(r)) < 0.015].copy()                                      # 1.5% delivered twice
    dup["received_ts"] = dup["received_ts"] + pd.to_timedelta(rng.integers(60, 1800, len(dup)), unit="s")
    r = pd.concat([r, dup], ignore_index=True)
    withheld = (r["machine_id"].map(lambda x: mby[x].line) == LATE_LINE) \
        & (r["sensor_ts"] >= pd.Timestamp(LATE_FROM)) & (r["sensor_ts"] < pd.Timestamp(LATE_TO))
    late_batch = r[withheld]
    r = r[~withheld & (r["received_ts"] < pd.Timestamp(until_ts))]
    cols = ["event_id", "machine_id", "sensor_ts", "received_ts", "vibration_rms", "temperature",
            "spindle_load_pct", "rpm"]

    def write_jsonl(df: pd.DataFrame, path: Path):
        df = df[cols].copy()
        for c in ("sensor_ts", "received_ts"):
            df[c] = df[c].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        df.to_json(path, orient="records", lines=True)

    r = r.sort_values(["received_ts", "event_id"], kind="stable")
    for day, part in r.groupby(r["received_ts"].dt.strftime("%Y-%m-%d"), sort=True):
        write_jsonl(part, out / "sensor_events" / f"events_{day}.jsonl")
    if inbox >= 3:   # client inbox 3: the gateway re-delivers three days of line B readings it had lost
        write_jsonl(late_batch.sort_values("sensor_ts"),
                    out / "sensor_events" / "late_redelivery_2026-03-10_to_2026-03-12.jsonl")

    manifest = dict(team=team.upper(), generated_until=(until_ts - timedelta(days=1)).date().isoformat(),
                    inbox_events_applied=inbox, machines=sum(m.created_at < until_ts for m in machines),
                    tickets=len(api_rows), shift_rows=len(shifts), sensor_events=int(len(r)),
                    files=dict(shift_logs=len(list((out / 'shift_logs').iterdir())),
                               sensor_events=len(list((out / 'sensor_events').iterdir()))))
    (out / "_manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest
