-- Validation should have rejected every zero or negative amount upstream.
-- If any reach the warehouse, the Python validation layer has a bug.
select *
from {{ ref('fct_transactions') }}
where amount <= 0
