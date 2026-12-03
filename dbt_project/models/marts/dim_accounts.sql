-- Account dimension: one row per credit card account.
select
    account_id,
    customer_id,
    product_name,
    credit_limit,
    apr_percent,
    opened_date,
    account_status,
    opening_balance
from {{ ref('stg_accounts') }}
