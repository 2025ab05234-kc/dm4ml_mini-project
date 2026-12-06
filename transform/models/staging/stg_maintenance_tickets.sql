select
    ticket_id,
    machine_id,
    ticket_type,
    cast(replace(reported_at, 'Z', '') as timestamp) as reported_at,
    cast(nullif(trim(replace(failure_at, 'Z', '')), '') as timestamp) as failure_at,
    status,
    cast(nullif(trim(replace(closed_at, 'Z', '')), '') as timestamp) as closed_at,
    technician,
    notes,
    cast(replace(updated_at, 'Z', '') as timestamp) as updated_at,
from {{ source('raw', 'maintenance_tickets') }}