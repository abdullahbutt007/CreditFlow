{{
  config(
    materialized = 'incremental',
    unique_key = 'transaction_id',
    incremental_strategy = 'delete+insert',
    on_schema_change = 'append_new_columns'
  )
}}

-- Transaction fact: one row per card transaction.
--
-- INCREMENTAL: after the first build, each run only processes transactions that
-- arrived in the last few days, instead of rebuilding the whole history.
-- The 3-day lookback re-processes recent days so that late-arriving transactions
-- and re-delivered days are picked up; delete+insert on transaction_id means
-- re-processed rows replace themselves rather than duplicating.
-- Full rebuild when needed:  dbt build --full-refresh

select
    t.transaction_id,
    t.account_id,
    a.customer_id,
    a.product_name,
    t.transaction_ts,
    t.transaction_date,
    t.arrival_date,
    t.merchant_name,
    t.merchant_category,
    t.amount,
    t.currency,
    t.transaction_status
from {{ ref('stg_transactions') }} t
join {{ ref('stg_accounts') }} a using (account_id)

{% if is_incremental() %}
where t.arrival_date >= (
    select {{ dbt.dateadd('day', -3, 'max(arrival_date)') }} from {{ this }}
)
{% endif %}
