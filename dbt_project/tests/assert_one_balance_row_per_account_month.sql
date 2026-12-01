-- The grain of fct_account_monthly_balances is one row per account per month.
-- Duplicates here would double-count balances in every report built on it.
select account_id, activity_month, count(*) as row_count
from {{ ref('fct_account_monthly_balances') }}
group by 1, 2
having count(*) > 1
