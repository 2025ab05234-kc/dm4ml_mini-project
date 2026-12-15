-- One row per machine/date/shift, typed. Blank downtime_minutes stays NULL (contract: never silently 0).
with src as (
    select
        *,
        row_number() over (
            partition by machine_id, shift_date, shift
            order by _ingested_at desc
        ) as rn
    from {{ source('raw', 'shift_logs') }}
)
select
    machine_id || '|' || shift_date || '|' || shift                       as shift_key,
    try_cast(shift_date as date)                                          as shift_date,
    shift,
    machine_id,
    operator_id,
    try_cast(planned_minutes as integer)                                  as planned_minutes,
    try_cast(run_minutes as integer)                                      as run_minutes,
    try_cast(nullif(trim(downtime_minutes), '') as integer)               as downtime_minutes,
    downtime_reason,
    try_cast(parts_produced as integer)                                   as parts_produced,
    try_cast(parts_rejected as integer)                                   as parts_rejected,
    nullif(trim(repair_order_ref), '')                                    as repair_order_ref,
    try_cast(replace(repair_order_raised_at, 'Z', '') as timestamp)       as repair_order_raised_at
from src
where rn = 1
