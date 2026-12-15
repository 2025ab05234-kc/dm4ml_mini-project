"""Point-in-time proof for features.training_set.   Run:  python -m src.pit_proof

1. every features_asof_ts is strictly before the end of its snapshot day
2. 300 random rows: n_readings_7d is recomputed from staging using ONLY readings known before snapshot_ts
3. no label uses information before snapshot_ts (labels recomputed from raw tickets)
4. client inbox 3 redelivered readings (if present) became known only after the last snapshot, so no feature used them
"""
from src.common import TRAINING_SET, connect


def main() -> None:
    con = connect(read_only=True)
    bad = con.execute(f"""SELECT count(*) FROM {TRAINING_SET}
                          WHERE features_asof_ts >= CAST(snapshot_date AS TIMESTAMP) + INTERVAL 1 DAY""").fetchone()[0]
    print(f"[1] rows with features_asof_ts >= snapshot_ts: {bad}  ->", "PASS" if bad == 0 else "FAIL")

    mismatch = con.execute(f"""
        WITH s AS (SELECT * FROM {TRAINING_SET} USING SAMPLE 300 ROWS (reservoir, 42))
        SELECT count(*) FROM s
        WHERE s.n_readings_7d <> (
            SELECT count(*) FROM staging.stg_sensor_readings r
            WHERE r.machine_id = s.machine_id
              AND r.known_ts <  CAST(s.snapshot_date AS TIMESTAMP) + INTERVAL 1 DAY
              AND r.known_ts >= CAST(s.snapshot_date AS TIMESTAMP) - INTERVAL 6 DAY)""").fetchone()[0]
    print(f"[2] sampled rows where n_readings_7d differs from a brute-force recount: {mismatch}  ->",
          "PASS" if mismatch == 0 else "FAIL")

    wrong = con.execute(f"""
        SELECT count(*) FROM {TRAINING_SET} t
        WHERE t.label_fail_7d <> CASE WHEN EXISTS (
            SELECT 1 FROM raw.maintenance_tickets b
            WHERE b.machine_id = t.machine_id AND b.ticket_type = 'breakdown' AND b.failure_at IS NOT NULL
              AND CAST(replace(b.failure_at, 'Z', '') AS TIMESTAMP) >= CAST(t.snapshot_date AS TIMESTAMP) + INTERVAL 1 DAY
              AND CAST(replace(b.failure_at, 'Z', '') AS TIMESTAMP) <  CAST(t.snapshot_date AS TIMESTAMP) + INTERVAL 8 DAY)
            THEN 1 ELSE 0 END""").fetchone()[0]
    print(f"[3] labels that disagree with raw breakdown tickets: {wrong}  ->", "PASS" if wrong == 0 else "FAIL")

    n_redelivered, early = con.execute(f"""
        SELECT count(*),
               count(*) FILTER (WHERE known_ts < (SELECT max(CAST(snapshot_date AS TIMESTAMP)) + INTERVAL 1 DAY
                                                  FROM {TRAINING_SET}))
        FROM staging.stg_sensor_readings
        WHERE NOT starts_with(source_file, 'events_')""").fetchone()
    print(f"[4] redelivered readings: {n_redelivered:,}; known before the last snapshot: {early}  ->",
          "PASS" if early == 0 else "FAIL")
    con.close()


if __name__ == "__main__":
    main()