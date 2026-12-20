with subscriptions as (
    select account_id, count(*) as subscriptions, countif(status = 'active') as active_subscriptions
    from {{ ref('stg_subscriptions') }}
    group by 1
),

billed as (
    select s.account_id, sum(i.amount) as lifetime_billed, countif(not i.paid) as unpaid_invoices
    from {{ ref('stg_invoices') }} as i
    join {{ ref('stg_subscriptions') }} as s using (subscription_id)
    group by 1
)

select
    a.account_id,
    a.company_name,
    a.plan,
    a.country,
    coalesce(s.subscriptions, 0) as subscriptions,
    coalesce(s.active_subscriptions, 0) as active_subscriptions,
    coalesce(b.lifetime_billed, 0) as lifetime_billed,
    coalesce(b.unpaid_invoices, 0) as unpaid_invoices
from {{ ref('stg_accounts') }} as a
left join subscriptions as s using (account_id)
left join billed as b using (account_id)
