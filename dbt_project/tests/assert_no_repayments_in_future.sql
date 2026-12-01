-- A repayment dated after today can't have happened yet.
select *
from {{ ref('stg_repayments') }}
where payment_date > current_date
