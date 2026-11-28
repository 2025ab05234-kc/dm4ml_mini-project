"""TorqueWorks pipeline runner - one entry point that works the same on Windows, macOS and Linux.

    python pipeline.py generate [--until YYYY-MM-DD] [--inbox N]   create your team's source data
    python pipeline.py api                                         run the mock maintenance API (foreground)
    python pipeline.py ingest                                      load all four sources into DuckDB (raw.*)
    python pipeline.py validate [--batch DIR]                      run data quality checks
    python pipeline.py transform                                   dbt build (staging + marts + tests)
    python pipeline.py features                                    build features.training_set
    python pipeline.py train                                       train, track in MLflow, register
    python pipeline.py all                                         ingest -> validate -> transform -> features -> train
    python pipeline.py check                                       self-check -> scorecard.json

Activate the virtual environment first (see README.md); on macOS/Linux use python3 if python is not found.
Do not change the command names: the scorecard, CI and the viva use them.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time

if sys.version_info < (3, 11):
    sys.exit("Python 3.11, 3.12 or 3.13 is required (you have %d.%d). See README.md." % sys.version_info[:2])

import tomllib  # noqa: E402
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def team_config() -> dict:
    cfg = tomllib.loads((ROOT / "team.toml").read_text(encoding="utf-8"))
    if not cfg.get("team_id") or "XX" in cfg["team_id"]:
        sys.exit("Set your team_id in team.toml first (for example team_id = \"MFG-07\").")
    return cfg


def run(cmd: list[str]) -> None:
    """Run one step as a child process; stop the pipeline if it fails."""
    print(f"\n=== {' '.join(Path(c).name if i == 0 else c for i, c in enumerate(cmd))}", flush=True)
    t0 = time.time()
    res = subprocess.run(cmd, cwd=ROOT)
    if res.returncode != 0:
        sys.exit(f"Step failed with exit code {res.returncode}: {' '.join(cmd)}")
    print(f"=== done in {time.time() - t0:.1f}s", flush=True)


PY = sys.executable


def dbt(*args: str) -> list[str]:
    exe = Path(PY).with_name("dbt.exe" if sys.platform == "win32" else "dbt")
    return [str(exe) if exe.exists() else "dbt", *args, "--project-dir", "transform", "--profiles-dir", "transform"]


STEPS = {
    "ingest": lambda a: run([PY, "-m", "src.ingest"]),
    "validate": lambda a: run([PY, "-m", "src.validate"] + (["--batch", a.batch] if a.batch else [])),
    "transform": lambda a: run(dbt("build")),
    "features": lambda a: run([PY, "-m", "src.features"]),
    "train": lambda a: run([PY, "-m", "src.train"]),
}
ORDER = ["ingest", "validate", "transform", "features", "train"]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("step", choices=["generate", "api", *ORDER, "all", "check"])
    p.add_argument("--until", help="generate: last day of data to release (default 2026-06-30)")
    p.add_argument("--inbox", type=int, default=None, help="generate: client-inbox events to apply (0-3)")
    p.add_argument("--batch", help="validate: check an external batch directory instead of data/sources")
    a = p.parse_args()

    if a.step == "generate":
        from generator.generate import generate
        cfg = team_config()
        inbox = a.inbox if a.inbox is not None else int(cfg.get("inbox", 0))
        m = generate(cfg["team_id"], ROOT / "data" / "sources", until=a.until, inbox=inbox)
        print("Generated:", m)
    elif a.step == "api":
        from generator.mockapi import serve_forever
        serve_forever(ROOT)
    elif a.step == "all":
        for s in ORDER:
            STEPS[s](a)
        print("\nPipeline finished. Run `python pipeline.py check` to refresh your scorecard.")
    elif a.step == "check":
        run([PY, "-m", "selfcheck"])
    else:
        STEPS[a.step](a)


if __name__ == "__main__":
    main()
