-- One row per account per month: how much was spent and how much was repaid.
-- Spend and repayments arrive in different months, so we full-outer-join them
-- and treat "no activity" as 0 rather than NULL.
with spend as (
    select
        account_id,
        date_trunc('month', transaction_date)   as activity_month,
        sum(amount)                             as spend_amount,
        count(*)                                as transaction_count
    from {{ ref('stg_transactions') }}
    where transaction_status = 'approved'       -- declined payments never hit the balance
    group by 1, 2
),

repaid as (
    select
        account_id,
        date_trunc('month', payment_date)       as activity_month,
        sum(amount)                             as repayment_amount,
        count(*)                                as repayment_count
    from {{ ref('stg_repayments') }}
    group by 1, 2
)

select
    coalesce(s.account_id, r.account_id)            as account_id,
    coalesce(s.activity_month, r.activity_month)    as activity_month,
    coalesce(s.spend_amount, 0)                     as spend_amount,
    coalesce(s.transaction_count, 0)                as transaction_count,
    coalesce(r.repayment_amount, 0)                 as repayment_amount,
    coalesce(r.repayment_count, 0)                  as repayment_count
from spend s
full outer join repaid r
    on  s.account_id = r.account_id
    and s.activity_month = r.activity_month
