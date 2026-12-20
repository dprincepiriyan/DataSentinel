-- revenue in US dollars by invoice month; fixed rates, as finance books them
select
    date_trunc(issued_on, month) as month,
    count(*) as invoices,
    round(sum(amount * case currency when 'USD' then 1.0 when 'EUR' then 1.08 when 'GBP' then 1.27 end), 2) as revenue_usd,
    countif(not paid) as unpaid_invoices
from {{ ref('stg_invoices') }}
group by 1
