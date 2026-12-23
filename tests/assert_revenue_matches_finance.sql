{{ config(severity=var('finance_severity', 'error')) }}

select *
from {{ ref('finance_reconciliation') }}
where (order_count_diff <> 0 or amount_diff <> 0)
  and order_date <> '2018-04-13'