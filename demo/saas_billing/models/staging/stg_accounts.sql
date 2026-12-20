select
    account_id,
    company_name,
    lower(contact_email) as contact_email,
    plan,
    upper(country) as country,
    signed_up_at
from {{ ref('raw_accounts') }}
