-- Recorded breakdowns. failure_at = when the machine failed (used for labels);
-- reported_at = when the ticket was raised (the earliest moment the failure was KNOWN).
select
    ticket_id,
    machine_id,
    failure_at,
    reported_at,
    closed_at
from {{ ref('stg_maintenance_tickets') }}
where ticket_type = 'breakdown'
  and failure_at is not null
