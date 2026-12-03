-- A transaction can arrive late, but never before it happened.
-- A failure here means a broken timestamp or arrival date upstream.
select *
from {{ ref('fct_transactions') }}
where arrival_date < transaction_date
