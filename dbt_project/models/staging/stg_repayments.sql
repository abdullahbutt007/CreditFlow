-- One row per repayment received.
select
    repayment_id,
    account_id,
    cast(payment_date as date)         as payment_date,
    amount,
    payment_method
from {{ source('processed', 'repayments') }}
