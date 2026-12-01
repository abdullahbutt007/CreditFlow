-- One row per customer. Clean names and proper types; nothing else.
select
    customer_id,
    first_name,
    last_name,
    lower(email)                       as email,
    email_valid                        as is_email_valid,
    cast(date_of_birth as date)        as date_of_birth,
    upper(postcode)                    as postcode,
    city,
    employment_status,
    annual_income,
    cast(signup_date as date)          as signup_date
from ({{ latest_snapshot('processed', 'customers') }}) as latest
