dbt source freshness

duckdb -ui jaffle_shop.duckdb


python scripts/load_batch.py 1
duckdb jaffle_shop.duckdb -c "drop schema staging cascade; drop view if exists main.stg_orders_events; drop view if exists main.stg_payments_events;"
dbt build --select staging
dbt build --select intermediate


dbt build --select stg_customers customers_snapshot


export PII_SALT=<my_salt_to_hash    >