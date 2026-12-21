"""Load one batch of raw files from data/batch_<n>/ into DuckDB.

Usage (from the project root, venv active):
    python scripts/load_batch.py 1
    python scripts/load_batch.py 2

What it does:
- CDC files (cdc_orders.csv, cdc_payments.csv) are APPENDED to
  staging.orders_events / staging.payments_events, like a Kafka sink would.
- customers.csv is a full daily export, so it REPLACES staging.customers.
- Every row gets _batch, _source_file and _loaded_at, so you can see where it came from.
- Re-running the same batch is safe: its old rows are deleted before inserting again.
- New columns in a file (e.g. payments.gateway in batch 2) are added to the table;
  older rows get NULL for them.

Schema and table names match models/staging/_sources.yaml.
"""

import os
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.environ.get("DUCKDB_PATH", ROOT / "jaffle_shop.duckdb"))  # same file as profiles.yml
SCHEMA = "raw"

# Explicit column types, so every batch lands with the same types.
# Timestamps in the files are UTC ("...Z"); we store them as plain TIMESTAMP in UTC.
# A column not listed here (a new one from the source team) is loaded as VARCHAR.
COLUMN_TYPES = {
    "event_id": "VARCHAR",
    "kafka_offset": "BIGINT",
    "op": "VARCHAR",
    "lsn": "BIGINT",
    "source_ts": "TIMESTAMP",
    "ingested_at": "TIMESTAMP",
    "id": "BIGINT",
    "user_id": "BIGINT",
    "order_id": "BIGINT",
    "status": "VARCHAR",
    "payment_method": "VARCHAR",
    "amount": "BIGINT",  # cents
    "gateway": "VARCHAR",
    "first_name": "VARCHAR",
    "last_name": "VARCHAR",
    "email": "VARCHAR",
    "phone": "VARCHAR",
    "is_test": "BOOLEAN",
    "created_at": "TIMESTAMP",
    "updated_at": "TIMESTAMP",
}

# file name -> (table name, load mode)
FILES = {
    "cdc_orders.csv": ("orders_events", "append"),
    "cdc_payments.csv": ("payments_events", "append"),
    "customers.csv": ("customers", "replace"),
}


def csv_columns(con, path):
    """Column names in the CSV header, in file order."""
    rows = con.execute(
        "SELECT column_name FROM (DESCRIBE SELECT * FROM read_csv(?, header=true, all_varchar=true))",
        [str(path)],
    ).fetchall()
    return [r[0] for r in rows]


def select_sql(columns, path, batch):
    """SELECT that reads the CSV as text and casts each column to its type."""
    casts = []
    for col in columns:
        typ = COLUMN_TYPES.get(col, "VARCHAR")
        if typ == "TIMESTAMP":
            # '2018-04-09T23:00:00.000Z' -> TIMESTAMPTZ -> UTC TIMESTAMP
            casts.append(f"CAST(CAST(\"{col}\" AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS TIMESTAMP) AS \"{col}\"")
        else:
            casts.append(f"CAST(\"{col}\" AS {typ}) AS \"{col}\"")
    casts += [
        f"{batch}::INTEGER AS _batch",
        f"'{path.relative_to(ROOT)}' AS _source_file",
        "now()::TIMESTAMP AS _loaded_at",
    ]
    return (
        "SELECT " + ", ".join(casts)
        + f" FROM read_csv('{path}', header=true, all_varchar=true)"
    )


def table_exists(con, table):
    return con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [SCHEMA, table],
    ).fetchone()[0] > 0


def add_new_columns(con, table, columns):
    existing = {
        r[0]
        for r in con.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = ? AND table_name = ?",
            [SCHEMA, table],
        ).fetchall()
    }
    for col in columns:
        if col not in existing:
            typ = COLUMN_TYPES.get(col, "VARCHAR")
            print(f"  new column {table}.{col} ({typ}) added")
            con.execute(f'ALTER TABLE {SCHEMA}.{table} ADD COLUMN "{col}" {typ}')


def load(batch):
    batch_dir = ROOT / "data" / f"batch_{batch}"
    if not batch_dir.is_dir():
        sys.exit(f"No folder {batch_dir}")

    con = duckdb.connect(str(DB_PATH))
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

    con.execute("BEGIN")
    for file_name, (table, mode) in FILES.items():
        path = batch_dir / file_name
        columns = csv_columns(con, path)
        select = select_sql(columns, path, batch)
        target = f"{SCHEMA}.{table}"

        if mode == "replace" or not table_exists(con, table):
            con.execute(f"CREATE OR REPLACE TABLE {target} AS {select}")
        else:
            add_new_columns(con, table, columns)
            con.execute(f"DELETE FROM {target} WHERE _batch = ?", [batch])  # makes re-runs safe
            con.execute(f"INSERT INTO {target} BY NAME {select}")

        n_file = con.execute(f"SELECT count(*) FROM {target} WHERE _batch = ?", [batch]).fetchone()[0]
        n_total = con.execute(f"SELECT count(*) FROM {target}").fetchone()[0]
        print(f"{target:<26} {mode:<7} +{n_file} rows from {file_name}, {n_total} rows in table")
    con.execute("COMMIT")
    con.close()


if __name__ == "__main__":
    if len(sys.argv) != 2 or not sys.argv[1].isdigit():
        sys.exit("Usage: python scripts/load_batch.py <batch number>")
    load(int(sys.argv[1]))
