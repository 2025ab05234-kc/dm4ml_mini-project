-- Sensor aggregates per machine per RECEIVED date (not sensor date).
-- Bucketing by arrival keeps features point-in-time safe: a reading that arrives 2 days late
-- only counts from the day it actually arrived.
select
    machine_id || '|' || cast(cast(received_ts as date) as varchar)   as sensor_day_key,
    machine_id,
    cast(received_ts as date)                                          as received_date,
    count(*)                                                           as n_readings,
    avg(vibration_rms)                                                 as vib_mean,
    max(vibration_rms)                                                 as vib_max,
    avg(temperature_c)                                                 as temp_mean,
    max(temperature_c)                                                 as temp_max,
    avg(spindle_load_pct)                                              as load_mean,
    avg(rpm)                                                           as rpm_mean,
    max(received_ts)                                                   as max_received_ts
from {{ ref('stg_sensor_readings') }}
group by 1, 2, 3
