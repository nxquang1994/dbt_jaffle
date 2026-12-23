select order_date, payment_method, count(*) as row_count
from {{ ref('fact_daily_revenue') }}
group by 1, 2
having count(*) > 1