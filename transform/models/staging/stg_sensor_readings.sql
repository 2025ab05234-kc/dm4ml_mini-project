-- Deduplicated sensor readings with temperature normalised to Celsius, plus known_ts.
--  * duplicate event_id deliveries: keep the earliest delivery
--  * replaced Line C sensors (TX-200) report Fahrenheit from the 2026-03-15 12:00 cut-over -> convert to Celsius
--  * Line D sensor clocks drift ahead, so point-in-time logic never uses sensor_ts
--  * known_ts = the moment the reading became available to us:
--        regular files (events_<date>.jsonl)  -> received_ts
--        client inbox 3 redelivery file       -> _ingested_at (its received_ts is the ORIGINAL, months-old arrival
--                                                time, but we only had the data once we ingested the file)
with src as (
    select
        event_id,
        machine_id,
        cast(replace(sensor_ts, 'Z', '') as timestamp)     as sensor_ts,
        cast(replace(received_ts, 'Z', '') as timestamp)   as received_ts,
        try_cast(vibration_rms as double)                  as vibration_rms,
        try_cast(temperature as double)                    as temperature_raw,
        try_cast(spindle_load_pct as double)               as spindle_load_pct,
        try_cast(rpm as double)                            as rpm,
        _source_file                                       as source_file,
        cast(replace(_ingested_at, 'Z', '') as timestamp)  as ingested_at
    from {{ source('raw', 'sensor_readings') }}
),
timed as (
    select
        *,
        case when starts_with(source_file, 'events_') then received_ts else ingested_at end as known_ts
    from src
),
dedup as (
    select *, row_number() over (partition by event_id order by known_ts, source_file) as rn
    from timed
)
select
    d.event_id,
    d.machine_id,
    d.sensor_ts,
    d.received_ts,
    d.known_ts,
    d.vibration_rms,
    d.temperature_raw,
    case
        when m.line = 'C' and m.temp_sensor_model = 'TX-200'
             and d.sensor_ts >= timestamp '2026-03-15 12:00:00'
        then round((d.temperature_raw - 32) * 5.0 / 9.0, 2)
        else d.temperature_raw
    end                                                    as temperature_c,
    d.spindle_load_pct,
    d.rpm,
    d.source_file
from dedup d
left join {{ ref('stg_machines') }} m on m.machine_id = d.machine_id
where d.rn = 1