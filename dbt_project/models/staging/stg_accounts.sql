-- One row per credit card account.
select
    account_id,
    customer_id,
    product                            as product_name,
    credit_limit,
    apr                                as apr_percent,
    cast(opened_date as date)          as opened_date,
    lower(status)                      as account_status
from ({{ latest_snapshot('processed', 'accounts') }}) as latest
