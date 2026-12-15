-- Shift facts with the moment each shift row became known (shift_end).
-- Shifts start at 06:00 (A), 14:00 (B), 22:00 (C) and last 8 hours; shift C ends the next morning.
select
    shift_key,
    machine_id,
    shift_date,
    shift,
    cast(shift_date as timestamp)
        + case shift when 'A' then interval 14 hour
                     when 'B' then interval 22 hour
                     else interval 30 hour end                   as shift_end,
    planned_minutes,
    run_minutes,
    downtime_minutes,
    downtime_reason,
    parts_produced,
    parts_rejected,
    case when parts_produced > 0 then parts_rejected * 1.0 / parts_produced end   as reject_rate,
    (downtime_reason = 'breakdown')                              as is_breakdown_shift,
    (downtime_reason = 'material_shortage')                      as is_shortage_shift
-- repair_order_* is deliberately NOT exposed: it is filled in AFTER a breakdown (label leakage).
from {{ ref('stg_shift_logs') }}
