-- One row per card transaction (approved and declined).
-- Source files are daily DELTAS: each holds the transactions that arrived that day,
-- including late arrivals from earlier days. Union every day, then keep one row per
-- transaction_id (the most recent file wins if a day was ever re-delivered).
with deduped as (
    select
        *,
        row_number() over (partition by transaction_id order by filename desc) as _row_num
    from {{ source('processed', 'transactions') }}
)

select
    transaction_id,
    account_id,
    transaction_ts,
    cast(transaction_ts as date)       as transaction_date,
    cast(arrival_date as date)         as arrival_date,
    merchant_name,
    merchant_category,
    amount,
    currency,
    lower(status)                      as transaction_status
from deduped
where _row_num = 1
