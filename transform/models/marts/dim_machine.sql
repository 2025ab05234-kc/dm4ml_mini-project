select
    machine_id,
    line,
    machine_type,
    model,
    criticality,
    temp_sensor_model,
    install_date,
    created_at
from {{ ref('stg_machines') }}
