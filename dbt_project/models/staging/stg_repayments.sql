-- One row per repayment received. Daily DELTA files, unioned and de-duplicated.
with deduped as (
    select
        *,
        row_number() over (partition by repayment_id order by filename desc) as _row_num
    from {{ source('processed', 'repayments') }}
)

select
    repayment_id,
    account_id,
    cast(payment_date as date)         as payment_date,
    cast(arrival_date as date)         as arrival_date,
    amount,
    payment_method
from deduped
where _row_num = 1
