
select
    customer_id,
    left(first_name, 1) || '***' as first_name_masked,
    left(last_name, 1) || '***'  as last_name_masked,
    {{ hash_pii('email') }}      as email_hash,
    {{ hash_pii('phone') }}      as phone_hash,
    is_test,
    dbt_valid_from               as valid_from,
    dbt_valid_to                 as valid_to,
    dbt_valid_to is null         as is_current
from {{ ref('customers_snapshot') }}