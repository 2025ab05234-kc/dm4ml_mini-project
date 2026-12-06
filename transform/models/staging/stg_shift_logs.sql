select
    cast(shift_date as date) as shift_date,
    shift,
    machine_id,
    operator_id,
    cast(planned_minutes as integer) as planned_minutes,
    cast(run_minutes as integer) as run_minutes,
    cast(nullif(trim(downtime_minutes), '') as integer) as downtime_minutes,
    downtime_reason,
    cast(parts_produced as integer) as parts_produced,
    cast(parts_rejected as integer) as parts_rejected,
    repair_order_ref,
    cast(
        nullif(trim(replace(repair_order_raised_at, 'Z', '')), '')
        as timestamp
    ) as repair_order_raised_at
from {{ source('raw', 'shift_logs') }}