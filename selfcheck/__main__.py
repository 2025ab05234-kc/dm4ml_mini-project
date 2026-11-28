"""TorqueWorks self-check (provided by the course; do not edit).

    python pipeline.py check

Run it after `python pipeline.py all`. It never changes your data except for one extra ingest run
(check C3). It writes scorecard.json, which you submit with each report. TAs re-run the same checks.
"""
from __future__ import annotations

import json
import warnings
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.common import (EXPERIMENT, MLFLOW_URI, MODEL_NAME, RAW_TABLES, REPORTS, SOURCES, TRAINING_SET,  # noqa
                        WAREHOUSE, connect, team, utcnow)

PY = sys.executable
warnings.filterwarnings("ignore")
results: list[dict] = []


def record(cid, name, status, detail=""):
    results.append(dict(id=cid, check=name, status=status, detail=" ".join(str(detail).split())))


class Missing(Exception):
    pass


def require_table(con, name, hint):
    schema, table = name.split(".")
    n = con.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
                    [schema, table]).fetchone()[0]
    if not n:
        raise Missing(f"{name} not found - run `pipeline.py {hint}`")


CHECKS = []


def safe(cid, name):
    def wrap(fn):
        def run():
            try:
                fn()
            except Missing as e:
                record(cid, name, "fail", str(e))
            except Exception as e:  # a crashing check is a failed check, not a crashed scorecard
                record(cid, name, "fail", f"{type(e).__name__}: {str(e)[:200]}")
        CHECKS.append(run)
        return run
    return wrap


def counts():
    con = connect(read_only=True)
    try:
        for t in RAW_TABLES:
            require_table(con, t, "ingest")
        return {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in RAW_TABLES}
    finally:
        con.close()


@safe("C1", "Sources generated for this team")
def c1():
    m = json.loads((SOURCES / "_manifest.json").read_text())
    tid = team()["team_id"].upper()
    ok = m["team"] == tid
    record("C1", "Sources generated for this team", "pass" if ok else "fail",
           f"team {m['team']}, data until {m['generated_until']}, inbox events {m['inbox_events_applied']}"
           + ("" if ok else f" (team.toml says {tid}: regenerate)"))


@safe("C2", "All four sources loaded")
def c2():
    c = counts()
    empty = [t for t, n in c.items() if n == 0]
    record("C2", "All four sources loaded", "fail" if empty else "pass",
           ", ".join(f"{t}={n:,}" for t, n in c.items()))


@safe("C3", "Re-running ingest adds no rows")
def c3():
    before = counts()
    r = subprocess.run([PY, "-m", "src.ingest"], cwd=ROOT, capture_output=True, text=True)
    if r.returncode != 0:
        return record("C3", "Re-running ingest adds no rows", "fail", "ingest failed on re-run: "
                      + (r.stderr or r.stdout)[-200:])
    after = counts()
    diff = {t: after[t] - before[t] for t in RAW_TABLES if after[t] != before[t]}
    record("C3", "Re-running ingest adds no rows", "fail" if diff else "pass",
           f"changed: {diff}" if diff else "row counts unchanged after a second run")


@safe("C4", "A data contract per source")
def c4():
    import yaml
    need = {"machines", "maintenance_tickets", "shift_logs", "sensor_readings"}
    found, bad = set(), []
    for f in (ROOT / "contracts").glob("*.y*ml"):
        doc = yaml.safe_load(f.read_text(encoding="utf-8")) or {}
        if doc.get("source") in need:
            missing = [k for k in ("owner", "schema", "freshness", "quality_rules") if not doc.get(k)]
            (bad.append(f"{f.name} missing {missing}") if missing else found.add(doc["source"]))
    miss = need - found
    record("C4", "A data contract per source", "fail" if miss or bad else "pass",
           "; ".join(bad + ([f"no complete contract for {sorted(miss)}"] if miss else [])) or "4 contracts")


@safe("C5", "Validation passes on your sources")
def c5():
    r = subprocess.run([PY, "-m", "src.validate"], cwd=ROOT, capture_output=True, text=True)
    rep = REPORTS / "validation_sources.json"
    if not rep.exists():
        return record("C5", "Validation passes on your sources", "fail", "reports/validation_sources.json missing")
    doc = json.loads(rep.read_text())
    n_rules = len(doc.get("rules", []))
    warns = sum(1 for x in doc.get("rules", []) if x.get("status") == "warn")
    record("C5", "Validation passes on your sources", "pass" if r.returncode == 0 and doc.get("passed") else "fail",
           f"{n_rules} rules, {warns} warnings, exit code {r.returncode}")


@safe("C6", "Hidden bad batch rejected")
def c6():
    batch = ROOT / "data" / "bad_batch"
    if not batch.exists():
        return record("C6", "Hidden bad batch rejected", "skip", "data/bad_batch not released yet")
    r = subprocess.run([PY, "-m", "src.validate", "--batch", str(batch)], cwd=ROOT, capture_output=True, text=True)
    rep = REPORTS / "validation_bad_batch.json"
    doc = json.loads(rep.read_text()) if rep.exists() else {}
    failed = [x["id"] for x in doc.get("rules", []) if x.get("status") == "fail"]
    ok = r.returncode != 0 and failed
    record("C6", "Hidden bad batch rejected", "pass" if ok else "fail",
           f"exit code {r.returncode}; {len(failed)} error rules fired: {', '.join(failed)}")


@safe("C7", "Transformation tests pass")
def c7():
    rr = ROOT / "transform" / "target" / "run_results.json"
    if not rr.exists():
        raise Missing("no dbt results yet - run `pipeline.py transform`")
    doc = json.loads(rr.read_text())
    res = doc["results"]
    bad = [x["unique_id"].split(".")[-1] for x in res if x["status"] not in ("success", "pass")]
    tests = sum(1 for x in res if x["unique_id"].startswith("test."))
    models = sum(1 for x in res if x["unique_id"].startswith("model."))
    record("C7", "Transformation tests pass", "fail" if bad or tests < 10 else "pass",
           f"{models} models, {tests} tests" + (f"; failing: {bad[:5]}" if bad else "")
           + ("" if tests >= 10 else "; at least 10 tests expected") + f"; last build {doc['metadata']['generated_at'][:16]}")


def training_set():
    con = connect(read_only=True)
    try:
        require_table(con, TRAINING_SET, "features")
        return con.execute(f"SELECT * FROM {TRAINING_SET}").df()
    finally:
        con.close()


@safe("C8", "Training set has the required columns")
def c8():
    df = training_set()
    need = {"machine_id", "snapshot_date", "label_fail_7d", "features_asof_ts"}
    miss = need - set(df.columns)
    record("C8", "Training set has the required columns", "fail" if miss or len(df) == 0 else "pass",
           f"{len(df):,} rows, {len(df.columns)} columns, positive rate {df['label_fail_7d'].mean():.1%}"
           if not miss else f"missing {sorted(miss)}")


@safe("C9", "No feature from the future")
def c9():
    import pandas as pd
    df = training_set()
    snap = pd.to_datetime(df["snapshot_date"]) + pd.Timedelta(days=1)
    asof = pd.to_datetime(df["features_asof_ts"])
    bad = int((asof >= snap).sum())
    record("C9", "No feature from the future", "fail" if bad else "pass",
           f"{bad:,} rows have features_asof_ts at or after the end of their snapshot day" if bad
           else "every features_asof_ts is before the end of its snapshot day")


@safe("C10", "Labels match the recorded breakdowns")
def c10():
    import pandas as pd
    df = training_set()
    con = connect(read_only=True)
    b = con.execute("""SELECT machine_id, failure_at FROM raw.maintenance_tickets
                       WHERE ticket_type = 'breakdown' AND failure_at IS NOT NULL""").df()
    con.close()
    b["failure_at"] = pd.to_datetime(b["failure_at"].str.replace("Z", ""))
    snap = pd.to_datetime(df["snapshot_date"]) + pd.Timedelta(days=1)
    fails = b.groupby("machine_id")["failure_at"].apply(list).to_dict()
    expect = [int(any(s <= f < s + pd.Timedelta(days=7) for f in fails.get(m, [])))
              for m, s in zip(df["machine_id"], snap)]
    agree = float((pd.Series(expect) == df["label_fail_7d"].astype(int).values).mean())
    record("C10", "Labels match the recorded breakdowns", "pass" if agree >= 0.99 else "fail",
           f"{agree:.1%} of labels agree with a breakdown in [end of snapshot day, +7 days)")


@safe("C11", "Leakage screen (no single feature is too good)")
def c11():
    from sklearn.metrics import roc_auc_score
    df = training_set()
    skip = {"label_fail_7d"}
    flagged = []
    y = df["label_fail_7d"].astype(int)
    for c in df.columns:
        if c in skip or not (df[c].dtype.kind in "biuf"):
            continue
        x = df[c].fillna(df[c].median() if df[c].notna().any() else 0)
        if x.nunique() < 2:
            continue
        auc = roc_auc_score(y, x)
        if max(auc, 1 - auc) > 0.95:
            flagged.append(f"{c} (AUC {max(auc, 1 - auc):.2f})")
    record("C11", "Leakage screen (no single feature is too good)", "fail" if flagged else "pass",
           ("suspicious: " + ", ".join(flagged) + ". Could this column be known only after a breakdown?")
           if flagged else "no numeric column predicts the label alone with AUC above 0.95")


@safe("C12", "At least 3 tracked runs with lineage tags")
def c12():
    import mlflow
    mlflow.set_tracking_uri(MLFLOW_URI)
    runs = mlflow.search_runs(experiment_names=[EXPERIMENT])
    if runs.empty:
        return record("C12", "At least 3 tracked runs with lineage tags", "fail", f"no runs in '{EXPERIMENT}'")
    import pandas as pd
    ok = runs[runs["status"] == "FINISHED"]

    def present(col):
        return ok[col].notna() if col in ok.columns else pd.Series(False, index=ok.index)
    good = ok[present("tags.git_commit") & present("tags.data_version") & (present("params.seed") | present("tags.seed"))]
    record("C12", "At least 3 tracked runs with lineage tags", "pass" if len(good) >= 3 else "fail",
           f"{len(ok)} finished runs, {len(good)} with git_commit, data_version and seed")


@safe("C13", "Champion model set by alias")
def c13():
    import mlflow
    from mlflow import MlflowClient
    mlflow.set_tracking_uri(MLFLOW_URI)
    v = MlflowClient().get_model_version_by_alias(MODEL_NAME, "champion")
    record("C13", "Champion model set by alias", "pass", f"{MODEL_NAME} version {v.version} (run {v.run_id[:8]})")


def main():
    if not WAREHOUSE.exists():
        record("C0", "Warehouse exists", "fail", f"{WAREHOUSE.relative_to(ROOT)} not found: run ingest first")
    else:
        for check in CHECKS:
            check()
    out = dict(team=team().get("team_id"), checked_at=utcnow(), python=sys.version.split()[0],
               platform=sys.platform, passed=sum(r["status"] == "pass" for r in results),
               failed=sum(r["status"] == "fail" for r in results),
               skipped=sum(r["status"] == "skip" for r in results), checks=results)
    (ROOT / "scorecard.json").write_text(json.dumps(out, indent=2))
    print(f"\nTorqueWorks scorecard - team {out['team']} - {out['checked_at']}\n")
    for r in results:
        print(f"  {r['status'].upper():4s}  {r['id']:4s} {r['check']:48s} {r['detail']}")
    print(f"\n  {out['passed']} passed, {out['failed']} failed, {out['skipped']} skipped -> scorecard.json")


main()
