select
    invoice_id,
    subscription_id,
    issued_at,
    date(issued_at) as issued_on,
    amount,
    currency,
    paid
from {{ ref('raw_invoices') }}
