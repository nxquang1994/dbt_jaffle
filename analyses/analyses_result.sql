create temp view o_full as select columns(lambda c: c not like '%loaded_at') from intermediate.int_orders_current;
create temp view o_inc  as select columns(lambda c: c not like '%loaded_at') from inc.intermediate.int_orders_current;
create temp view p_full as select columns(lambda c: c not like '%loaded_at') from intermediate.int_payments_current;
create temp view p_inc  as select columns(lambda c: c not like '%loaded_at') from inc.intermediate.int_payments_current;

select 'orders' as tbl,
       (select count(*) from (from o_full except from o_inc)) as only_in_full,
       (select count(*) from (from o_inc except from o_full)) as only_in_incremental
union all
select 'payments',
       (select count(*) from (from p_full except from p_inc)),
       (select count(*) from (from p_inc except from p_full));
SQL