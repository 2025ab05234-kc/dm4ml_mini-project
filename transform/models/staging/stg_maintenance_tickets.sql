-- One row per ticket (raw already holds the latest version), typed. All timestamps are UTC.
select
    ticket_id,
    machine_id,
    ticket_type,
    status,
    cast(replace(reported_at, 'Z', '') as timestamp)             as reported_at,
    try_cast(replace(failure_at, 'Z', '') as timestamp)          as failure_at,
    try_cast(replace(closed_at, 'Z', '') as timestamp)           as closed_at,
    technician,
    notes,
    cast(replace(updated_at, 'Z', '') as timestamp)              as updated_at
from {{ source('raw', 'maintenance_tickets') }}
