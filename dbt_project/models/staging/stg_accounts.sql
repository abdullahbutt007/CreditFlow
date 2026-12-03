-- One row per credit card account.
select
    account_id,
    customer_id,
    product                            as product_name,
    credit_limit,
    apr                                as apr_percent,
    cast(opened_date as date)          as opened_date,
    lower(status)                      as account_status,
    coalesce(opening_balance, 0)       as opening_balance   -- balance brought forward when the feed started
from ({{ latest_snapshot('processed', 'accounts') }}) as latest
