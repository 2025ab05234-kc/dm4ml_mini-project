"""Shared paths and helpers (provided by the course). Keep these names: the scorecard relies on them."""
from __future__ import annotations

import tomllib
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
SOURCES = ROOT / "data" / "sources"            # written by `python pipeline.py generate`
WAREHOUSE = ROOT / "data" / "warehouse" / "torqueworks.duckdb"
REPORTS = ROOT / "reports"                     # validation results and other evidence
API_URL = "http://127.0.0.1:8765"
MLFLOW_URI = f"sqlite:///{(ROOT / 'mlflow.db').as_posix()}"
EXPERIMENT = "torqueworks-failure"
MODEL_NAME = "torqueworks-failure-model"

# Table names the scorecard looks for
RAW_TABLES = ["raw.machines", "raw.maintenance_tickets", "raw.shift_logs", "raw.sensor_readings"]
TRAINING_SET = "features.training_set"         # one row per machine per day, see the brief


def connect(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    WAREHOUSE.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(WAREHOUSE), read_only=read_only)


def team() -> dict:
    return tomllib.loads((ROOT / "team.toml").read_text(encoding="utf-8"))


def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
