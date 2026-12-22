select
    id as customer_id,
    nullif(trim(email), '') as email,
    cast(updated_at as timestamp) as updated_at,
    * exclude(id, email, updated_at)
from {{ source('raw', 'customers') }}

