"""Features: build features.training_set from your dbt models.                    Owner: ML engineer

Required shape (checked by the scorecard, C8-C11):
  * one row per machine per day: machine_id, snapshot_date
  * the snapshot is taken at the END of snapshot_date, i.e. at snapshot_ts = snapshot_date + 1 day, 00:00 UTC
  * label_fail_7d = 1 if the machine has a breakdown (failure_at) in [snapshot_ts, snapshot_ts + 7 days), else 0
  * features_asof_ts = the latest source timestamp that any feature in the row used; it must be < snapshot_ts
  * every other column is a feature you can defend in the viva

Point-in-time rule: a feature may only use information that existed before snapshot_ts. Be suspicious of any
column that is filled in AFTER the event you are predicting - the scorecard flags a feature that predicts the
label almost perfectly on its own (C11).

Tip: write the logic as SQL against staging.* and marts.* and run it here with DuckDB, as in the example.
Run with:  python pipeline.py features
"""
from src.common import TRAINING_SET, connect

SQL = f"""
CREATE SCHEMA IF NOT EXISTS features;
CREATE OR REPLACE TABLE {TRAINING_SET} AS
-- TODO: replace this placeholder with your snapshots, features and labels
SELECT machine_id,
       DATE '2026-01-31'            AS snapshot_date,
       TIMESTAMP '2026-01-31 00:00' AS features_asof_ts,
       0                            AS label_fail_7d
FROM staging.stg_machines
"""


def main() -> None:
    con = connect()
    con.execute(SQL)
    n, pos = con.execute(f"SELECT count(*), sum(label_fail_7d) FROM {TRAINING_SET}").fetchone()
    print(f"{TRAINING_SET}: {n:,} rows, {pos or 0:,} positive")
    con.close()


if __name__ == "__main__":
    main()
