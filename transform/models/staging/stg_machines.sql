-- Worked example provided by the course: clean types, one row per machine.
select
    machine_id,
    line,
    machine_type,
    model,
    criticality,
    temp_sensor_model,
    cast(install_date as date)                          as install_date,
    cast(replace(created_at, 'Z', '') as timestamp)     as created_at,   -- all timestamps are UTC
    cast(replace(updated_at, 'Z', '') as timestamp)     as updated_at
from {{ source('raw', 'machines') }}
