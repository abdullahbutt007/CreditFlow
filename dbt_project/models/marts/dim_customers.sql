-- Customer dimension: who the customer is, plus a summary of their accounts.
with accounts as (
    select
        customer_id,
        count(*)                                                  as account_count,
        sum(case when account_status = 'active' then 1 else 0 end) as active_account_count,
        sum(credit_limit)                                         as total_credit_limit
    from {{ ref('stg_accounts') }}
    group by 1
)

select
    c.customer_id,
    c.first_name,
    c.last_name,
    c.email,
    c.is_email_valid,
    c.date_of_birth,
    {{ dbt.datediff('c.date_of_birth', 'current_date', 'year') }} as age,
    c.city,
    c.postcode,
    c.employment_status,
    c.annual_income,
    c.signup_date,
    coalesce(a.account_count, 0)                        as account_count,
    coalesce(a.active_account_count, 0)                 as active_account_count,
    coalesce(a.total_credit_limit, 0)                   as total_credit_limit
from {{ ref('stg_customers') }} c
left join accounts a using (customer_id)
