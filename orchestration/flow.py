"""Orchestration (Session 10).                                                     Owner: DataOps engineer

Wrap the pipeline steps in a Prefect flow (or another orchestrator you can justify) so that:
  * each step is a task with retries (the maintenance API fails now and then)
  * the flow runs on a daily schedule
  * you can backfill a past date range, e.g. after client inbox 3 re-delivers three days of line B readings,
    and show which downstream tables were rebuilt

Install Prefect first:             python -m pip install -r requirements-orchestration.txt
Run locally:                       python orchestration/flow.py
This file is a skeleton; pipeline.py stays the simple way to run the steps by hand.
"""
import subprocess
import sys
from pathlib import Path

from prefect import flow, task

ROOT = Path(__file__).resolve().parents[1]


@task(retries=3, retry_delay_seconds=10)
def step(name: str) -> None:
    subprocess.run([sys.executable, "pipeline.py", name], cwd=ROOT, check=True)


@flow(name="torqueworks-daily", log_prints=True)
def daily() -> None:
    for name in ["ingest", "validate", "transform", "features", "train"]:
        step(name)


# TODO: a backfill flow that takes a start and end date, and a schedule (for example with daily.serve(cron=...))

if __name__ == "__main__":
    daily()
