dbt source freshness

# DuckDB commands
Run DuckDB command
duckdb jaffle_shop.duckdb -c "drop schema staging cascade; drop view if exists main.stg_orders_events; drop view if exists 

Start duckDB UI
duckdb -ui jaffle_shop.duckdb

## Load raw to duckdb
python scripts/load_batch.py 1

### DBT build commands
dbt build --select staging
dbt build --select intermediate

dbt build --select stg_customers customers_snapshot

Build everything that depends on int_orders_current
dbt build --select int_orders_current+ --full-refresh>

### env var config
export PII_SALT=<my_salt_to_hash    

### DuckDB sql inline command
tail -3 docs/build_batch_1.txt
duckdb jaffle_shop.duckdb -c "select count(*) from snapshots.customers_snapshot"
grep SCHEMA scripts/load_batch.py


duckdb jaffle_shop.duckdb <<'SQL'
attach '../jaffle_shop_incremental.duckdb' as inc (read_only);

