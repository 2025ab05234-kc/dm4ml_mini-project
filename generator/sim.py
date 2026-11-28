"""TorqueWorks plant simulator.

Simulates 44 CNC machines for the first half of 2026 at 30-minute resolution and
returns plain Python/pandas structures. `generate.py` turns them into the four
source systems. Everything is driven by one seed, so the same team ID always
produces the same plant history.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

UTC = timezone.utc
START = datetime(2026, 1, 1, tzinfo=UTC)
END = datetime(2026, 7, 1, tzinfo=UTC)          # exclusive
STEP = timedelta(minutes=30)
N_STEPS = int((END - START) / STEP)

MACHINE_TYPES = {
    #            base vibration (mm/s), base temp (C), parts per run-minute, nominal rpm
    "CNC-Lathe": (2.2, 41.0, 0.55, 2400),
    "CNC-Mill": (2.8, 44.0, 0.40, 3200),
    "Grinder": (1.6, 38.0, 0.70, 1800),
    "Drill": (2.0, 36.0, 0.90, 1500),
}
LINES = ["A", "B", "C", "D"]
SENSOR_SWAP_AT = datetime(2026, 3, 15, 10, 0, tzinfo=UTC)   # line C temperature sensors replaced
NEW_MACHINES_AT = datetime(2026, 4, 1, tzinfo=UTC)          # M041-M044 commissioned
LATE_LINE, LATE_FROM, LATE_TO = "B", datetime(2026, 3, 10, tzinfo=UTC), datetime(2026, 3, 13, tzinfo=UTC)


def team_seed(team: str) -> int:
    return int(hashlib.sha256(team.strip().upper().encode()).hexdigest()[:8], 16)


@dataclass
class Machine:
    machine_id: str
    line: str
    machine_type: str
    model: str
    install_date: str
    criticality: str
    created_at: datetime
    wear_rate: float
    drift_s_per_day: float
    vib_scale: float
    temp_offset: float
    steps: dict = field(default_factory=dict)


def _ts(i: int) -> datetime:
    return START + i * STEP


def simulate(team: str) -> dict:
    rng = np.random.default_rng(team_seed(team))
    machines: list[Machine] = []
    types = list(MACHINE_TYPES)
    for n in range(1, 45):
        line = LINES[(n - 1) % 4] if n <= 40 else LINES[(n - 41) % 4]
        mtype = types[int(rng.integers(0, 4))]
        created = START - timedelta(days=int(rng.integers(200, 2500))) if n <= 40 else NEW_MACHINES_AT
        machines.append(Machine(
            machine_id=f"M{n:03d}", line=line, machine_type=mtype,
            model=f"{mtype.split('-')[-1][:3].upper()}-{int(rng.integers(1, 4)) * 100}",
            install_date=(created.date()).isoformat(),
            criticality=str(rng.choice(["high", "medium", "low"], p=[0.3, 0.5, 0.2])),
            created_at=created,
            wear_rate=float(rng.lognormal(np.log(1 / 9000), 0.3)),
            drift_s_per_day=float(rng.uniform(25, 55)) if line == "D" else 0.0,
            vib_scale=float(rng.uniform(0.9, 1.1)),
            temp_offset=float(rng.normal(0, 1.2)),
        ))

    readings, events, shifts_down = [], [], []
    breakdowns, preventives = [], []

    for m in machines:
        bv, bt, ppm, rpm0 = MACHINE_TYPES[m.machine_type]
        first = 0 if m.created_at <= START else int((m.created_at - START) / STEP)
        d, fault_rate = 0.0, 0.0
        thr = rng.normal(1.0, 0.08)
        down_until, down_kind = -1, None
        next_pm = first + int(rng.integers(10, 30)) * 48
        for i in range(first, N_STEPS):
            t = _ts(i)
            if i < down_until:
                shifts_down.append((m.machine_id, i, down_kind))
                continue
            # planned preventive maintenance: 8 hours, partially resets wear and clears early faults
            if i >= next_pm:
                pm_len = 16
                preventives.append(dict(machine_id=m.machine_id, start=t, end=_ts(i + pm_len)))
                down_until, down_kind = i + pm_len, "planned_maintenance"
                d *= 0.35
                if fault_rate and d < 0.4:
                    fault_rate = 0.0
                next_pm = i + int(rng.integers(28, 36)) * 48
                shifts_down.append((m.machine_id, i, down_kind))
                continue
            hour = t.hour
            load = {0: 0.62, 1: 0.84, 2: 0.78}[0 if hour < 6 or hour >= 22 else (1 if hour < 14 else 2)]
            load = float(np.clip(load + rng.normal(0, 0.06), 0.3, 1.0))
            if fault_rate == 0.0 and rng.random() < 1 / 1700:
                fault_rate = float(rng.uniform(1 / 420, 1 / 170))
            d += m.wear_rate * (0.6 + load) + fault_rate * rng.uniform(0.6, 1.4)
            if d >= thr:
                fail_at = t + timedelta(minutes=int(rng.integers(0, 30)))
                dur = int(rng.integers(12, 61))          # 6 to 30 hours down
                breakdowns.append(dict(machine_id=m.machine_id, failure_at=fail_at, repair_end=_ts(i + dur),
                                       cause=str(rng.choice(["spindle bearing", "coolant pump", "servo drive",
                                                             "tool holder", "hydraulic leak"]))))
                d, fault_rate, thr = 0.0, 0.0, rng.normal(1.0, 0.08)
                down_until, down_kind = i + dur, "breakdown"
                shifts_down.append((m.machine_id, i, down_kind))
                continue
            vib = bv * m.vib_scale * (1 + 0.08 * rng.standard_normal()) + bv * 2.4 * d ** 2 + 0.3 * load
            temp = bt + m.temp_offset + 9.0 * d + 6.0 * load + rng.normal(0, 1.1)
            readings.append((m.machine_id, i, round(float(vib), 3), round(float(temp), 2),
                             round(load * 100, 1), int(rpm0 * (0.7 + 0.3 * load) + rng.normal(0, 25))))

    return dict(machines=machines, readings=readings, down=shifts_down,
                breakdowns=breakdowns, preventives=preventives, rng=rng)
