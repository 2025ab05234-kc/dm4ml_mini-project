with typed_readings as (
    select
        event_id,
        machine_id,
        cast(replace(sensor_ts, 'Z', '') as timestamp) as sensor_ts,
        cast(replace(received_ts, 'Z', '') as timestamp) as received_ts,
        cast(vibration_rms as double) as vibration_rms,
        cast(temperature as double) as raw_temperature,
        cast(spindle_load_pct as double) as spindle_load_pct,
        cast(rpm as integer) as rpm,
        _source_file,
        _ingested_at
    from {{ source('raw', 'sensor_readings') }}
),

machine_context as (
    select
        readings.*,
        machines.line,
        machines.temp_sensor_model
    from typed_readings as readings
    left join {{ ref('stg_machines') }} as machines
        on readings.machine_id = machines.machine_id
),

normalized as (
    select
        *,
        case
            when line = 'C'
                and temp_sensor_model = 'TX-200'
                and sensor_ts >= timestamp '2026-03-15 12:00:00'
            then (raw_temperature - 32.0) * 5.0 / 9.0
            else raw_temperature
        end as temperature
    from machine_context
),

ranked_readings as (
    select
        *,
        row_number() over (
            partition by event_id
            order by received_ts asc, _ingested_at asc, _source_file asc
        ) as event_rank
    from normalized
)

select
    event_id,
    machine_id,
    sensor_ts,
    received_ts,
    vibration_rms,
    temperature,
    spindle_load_pct,
    rpm
from ranked_readings
where event_id is null or event_rank = 1