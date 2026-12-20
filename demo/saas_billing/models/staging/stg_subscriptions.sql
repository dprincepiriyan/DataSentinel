select
    subscription_id,
    account_id,
    plan,
    status,
    started_on,
    ended_on,
    monthly_price
from {{ ref('raw_subscriptions') }}
