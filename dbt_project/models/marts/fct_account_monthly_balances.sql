-- Monthly balance per account: the core credit-risk view.
-- balance       = balance brought forward + everything spent since - everything repaid since
-- utilisation % = balance / credit limit (lenders watch anything above ~80-90%)
with monthly as (
    select * from {{ ref('int_account_monthly_activity') }}
),

running as (
    select
        m.account_id,
        m.activity_month,
        m.spend_amount,
        m.repayment_amount,
        a.opening_balance + sum(m.spend_amount - m.repayment_amount) over (
            partition by m.account_id
            order by m.activity_month
            rows between unbounded preceding and current row
        ) as closing_balance
    from monthly m
    join {{ ref('stg_accounts') }} a using (account_id)
)

select
    r.account_id,
    a.customer_id,
    a.product_name,
    r.activity_month,
    round(r.spend_amount, 2)                                   as spend_amount,
    round(r.repayment_amount, 2)                               as repayment_amount,
    round(r.closing_balance, 2)                                as closing_balance,
    a.credit_limit,
    round(100.0 * r.closing_balance / a.credit_limit, 1)       as utilisation_pct,
    r.closing_balance > a.credit_limit                         as is_over_limit
from running r
join {{ ref('stg_accounts') }} a using (account_id)
