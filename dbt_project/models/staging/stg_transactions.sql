-- One row per card transaction (approved and declined).
select
    transaction_id,
    account_id,
    transaction_ts,
    cast(transaction_ts as date)       as transaction_date,
    merchant_name,
    merchant_category,
    amount,
    currency,
    lower(status)                      as transaction_status
from ({{ latest_snapshot('processed', 'transactions') }}) as latest
