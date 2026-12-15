-- Sensor aggregates per machine per KNOWN date (not sensor date).
-- known_ts = received_ts for regular files, ingestion time for the inbox 3 redelivery.
-- Bucketing by known date keeps features point-in-time safe: a reading only counts from the day we actually had it.
select
    machine_id || '|' || cast(cast(known_ts as date) as varchar)      as sensor_day_key,
    machine_id,
    cast(known_ts as date)                                             as known_date,
    count(*)                                                           as n_readings,
    avg(vibration_rms)                                                 as vib_mean,
    max(vibration_rms)                                                 as vib_max,
    avg(temperature_c)                                                 as temp_mean,
    max(temperature_c)                                                 as temp_max,
    avg(spindle_load_pct)                                              as load_mean,
    avg(rpm)                                                           as rpm_mean,
    max(known_ts)                                                      as max_known_ts
from {{ ref('stg_sensor_readings') }}
group by 1, 2, 3