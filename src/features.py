"""Features: build features.training_set from the dbt marts.                       Owner: ML engineer

One row per machine per day. Snapshot is taken at the END of snapshot_date (snapshot_ts = date + 1 day, 00:00 UTC).
label_fail_7d = 1 if a breakdown (failure_at) falls in [snapshot_ts, snapshot_ts + 7 days).

Point-in-time rules used here:
  * sensor features use readings by KNOWN date <= snapshot_date (known_ts = received_ts, or the ingestion time
    for the client inbox 3 redelivery, so redelivered readings only count from the day we actually had them)
  * shift features use only shifts whose shift_end < snapshot_ts
  * breakdown history uses tickets whose reported_at < snapshot_ts (a failure is known when it is reported)
  * repair_order_* columns from the shift logs are NOT used: they are filled in after the breakdown (leakage)
  * features_asof_ts = latest source timestamp that any feature of the row used
Run with:  python pipeline.py features
"""
from src.common import TRAINING_SET, connect

SQL = f"""
CREATE SCHEMA IF NOT EXISTS features;
CREATE OR REPLACE TABLE {TRAINING_SET} AS
WITH last_day AS (        -- last snapshot whose full 7-day label window is inside the regular data stream
    SELECT CAST(max(received_ts) AS DATE) - 7 AS d
    FROM staging.stg_sensor_readings
    WHERE starts_with(source_file, 'events_')
),
calendar AS (
    SELECT CAST(x AS DATE) AS snapshot_date
    FROM (SELECT unnest(generate_series(TIMESTAMP '2026-01-01', TIMESTAMP '2026-12-31', INTERVAL 1 DAY)) AS x)
),
spine AS (
    SELECT m.machine_id, m.line, m.machine_type, m.criticality,
           c.snapshot_date,
           CAST(c.snapshot_date AS TIMESTAMP) + INTERVAL 1 DAY AS snapshot_ts
    FROM marts.dim_machine m
    JOIN calendar c
      ON c.snapshot_date >= greatest(CAST(m.created_at AS DATE) + 7, DATE '2026-01-08')
    CROSS JOIN last_day l
    WHERE c.snapshot_date <= l.d
),
sensor AS (
    SELECT s.machine_id, s.snapshot_date,
           avg(d.vib_mean)  FILTER (WHERE d.known_date = s.snapshot_date) AS vib_mean_1d,
           avg(d.vib_mean)                                                AS vib_mean_7d,
           max(d.vib_max)                                                 AS vib_max_7d,
           avg(d.temp_mean) FILTER (WHERE d.known_date = s.snapshot_date) AS temp_mean_1d,
           avg(d.temp_mean)                                               AS temp_mean_7d,
           max(d.temp_max)                                                AS temp_max_7d,
           avg(d.load_mean)                                               AS load_mean_7d,
           avg(d.rpm_mean)                                                AS rpm_mean_7d,
           sum(d.n_readings)                                              AS n_readings_7d,
           max(d.max_known_ts)                                            AS sensor_asof
    FROM spine s
    JOIN marts.fct_sensor_daily d
      ON d.machine_id = s.machine_id
     AND d.known_date BETWEEN s.snapshot_date - 6 AND s.snapshot_date
    GROUP BY s.machine_id, s.snapshot_date
),
shifts AS (
    SELECT s.machine_id, s.snapshot_date,
           sum(f.downtime_minutes)                          AS downtime_min_7d,
           avg(f.run_minutes)                               AS run_min_avg_7d,
           sum(f.parts_rejected) * 1.0 / nullif(sum(f.parts_produced), 0) AS reject_rate_7d,
           avg(f.reject_rate) FILTER (WHERE f.shift_end > s.snapshot_ts - INTERVAL 3 DAY) AS reject_rate_3d,
           count(*) FILTER (WHERE f.is_breakdown_shift)     AS breakdown_shifts_7d,
           count(*) FILTER (WHERE f.is_shortage_shift)      AS shortage_shifts_7d,
           max(f.shift_end)                                 AS shift_asof
    FROM spine s
    JOIN marts.fct_shifts f
      ON f.machine_id = s.machine_id
     AND f.shift_end < s.snapshot_ts
     AND f.shift_end >= s.snapshot_ts - INTERVAL 7 DAY
    GROUP BY s.machine_id, s.snapshot_date
),
history AS (
    SELECT s.machine_id, s.snapshot_date,
           date_diff('day', max(b.failure_at), s.snapshot_ts)                       AS days_since_breakdown,
           count(*) FILTER (WHERE b.failure_at >= s.snapshot_ts - INTERVAL 30 DAY)  AS breakdowns_30d,
           count(*)                                                                 AS breakdowns_total,
           max(b.reported_at)                                                       AS history_asof
    FROM spine s
    JOIN marts.fct_breakdowns b
      ON b.machine_id = s.machine_id AND b.reported_at < s.snapshot_ts
    GROUP BY s.machine_id, s.snapshot_date, s.snapshot_ts
)
SELECT
    sp.machine_id,
    sp.snapshot_date,
    CASE WHEN EXISTS (SELECT 1 FROM marts.fct_breakdowns b
                      WHERE b.machine_id = sp.machine_id
                        AND b.failure_at >= sp.snapshot_ts
                        AND b.failure_at <  sp.snapshot_ts + INTERVAL 7 DAY)
         THEN 1 ELSE 0 END                                   AS label_fail_7d,
    greatest(coalesce(se.sensor_asof, TIMESTAMP '1900-01-01'),
             coalesce(sh.shift_asof,  TIMESTAMP '1900-01-01'),
             coalesce(hi.history_asof, TIMESTAMP '1900-01-01')) AS features_asof_ts,
    sp.line, sp.machine_type, sp.criticality,
    se.vib_mean_1d, se.vib_mean_7d, se.vib_max_7d,
    se.vib_mean_1d / nullif(se.vib_mean_7d, 0)               AS vib_ratio_1d_7d,
    se.temp_mean_1d, se.temp_mean_7d, se.temp_max_7d,
    se.load_mean_7d, se.rpm_mean_7d,
    coalesce(se.n_readings_7d, 0)                            AS n_readings_7d,
    sh.downtime_min_7d, sh.run_min_avg_7d, sh.reject_rate_7d, sh.reject_rate_3d,
    coalesce(sh.breakdown_shifts_7d, 0)                      AS breakdown_shifts_7d,
    coalesce(sh.shortage_shifts_7d, 0)                       AS shortage_shifts_7d,
    hi.days_since_breakdown,
    coalesce(hi.breakdowns_30d, 0)                           AS breakdowns_30d,
    coalesce(hi.breakdowns_total, 0)                         AS breakdowns_total
FROM spine sp
LEFT JOIN sensor  se USING (machine_id, snapshot_date)
LEFT JOIN shifts  sh USING (machine_id, snapshot_date)
LEFT JOIN history hi USING (machine_id, snapshot_date)
"""


def main() -> None:
    con = connect()
    con.execute(SQL)
    n, pos = con.execute(f"SELECT count(*), sum(label_fail_7d) FROM {TRAINING_SET}").fetchone()
    print(f"{TRAINING_SET}: {n:,} rows, {pos or 0:,} positive ({(pos or 0) / max(n, 1):.1%})")
    con.close()


if __name__ == "__main__":
    main()