-- Transaction fact: one row per card transaction, with the keys needed to
-- join to customers and accounts.
select
    t.transaction_id,
    t.account_id,
    a.customer_id,
    a.product_name,
    t.transaction_ts,
    t.transaction_date,
    t.merchant_name,
    t.merchant_category,
    t.amount,
    t.currency,
    t.transaction_status
from {{ ref('stg_transactions') }} t
join {{ ref('stg_accounts') }} a using (account_id)
