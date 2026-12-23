# Jaffle Shop: CDC events to daily revenue

## 1. Summary

- We turn raw order and payment change events, plus the daily customer exports, into a daily revenue table for Finance.
- We built it with dbt and DuckDB.
- 27 of the 31 Finance rows match exactly. The other 4 are all on 13 April 2018 (see section 8).
- An incremental build gives the same result as a full refresh.
- We apply SCD type 2 to track the history of customer changes.
- We used AI to help write `scripts/load_batch.py`, which loads the raw files into DuckDB.

## 2. How to run it

Put the `data/` folder from the test in the project root first, because Git ignores it.

```bash
# Install
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export PII_SALT='<any secret text>'    # the build fails without it

# Batch 1
python scripts/load_batch.py 1
dbt build --exclude assert_revenue_matches_finance warn_revenue_known_gap

# Batch 2
python scripts/load_batch.py 2
dbt build
```

- We must build batch 1 before loading batch 2. Each load replaces `customers`, so the snapshot has to see the first export.
- We leave out the two Finance tests in batch 1, because Finance's file covers dates up to 16 April.
- The build outputs are in `docs/`: [batch 1](docs/build_batch_1.txt) (PASS=31 WARN=2 ERROR=0) and [batch 2](docs/build_batch_2.txt) (PASS=33 WARN=2 ERROR=0).

## 3. Project structure

| Layer | What it does | Materialized as |
|---|---|---|
| `raw` | Keeps the files as they arrived, loaded by `scripts/load_batch.py` | tables |
| `staging` | Fixes types and removes duplicate events | views |
| `intermediate` | Keeps the event logs and the current orders and payments, then joins payments to orders and customers | incremental, except `int_payments_enriched` (table) |
| `snapshots` | Keeps the customer history | snapshot |
| `marts` | Has `fact_daily_revenue`, `dim_customers_history` and `finance_reconciliation` | tables, except `finance_reconciliation` (view) |

- Orders and payments go through raw -> staging -> intermediate -> marts.
- Customers go through raw -> staging -> snapshots. Then `dim_customers_history` and `int_payments_enriched` read from the snapshot.
- We separate the current-state models from the event logs, so each current table is clean and has just enough data: one row per order or payment. The full history stays in the event logs, so it does not make the current tables messy.
- After batch 2, the customer history has 500 customers and 515 versions. Each of the 15 changes added one new version.

## 4. Incremental approach

- Each run reads only the newly loaded rows, using `_loaded_at`.
- We use `delete+insert` with a `unique_key` to keep one row per order or payment.
- We remove duplicate events by `event_id`: orders go from 9,590 to 9,348, and payments from 7,050 to 6,927.
- We keep deleted orders and mark them as `is_deleted` (13 orders).
- We keep the event with the highest `lsn`, not the last one to arrive. The `lsn` is the position of the change in the PostgreSQL WAL, so it shows the real order of changes.
- For example, order 182 was shipped on 11 April and completed on 12 April, but the `shipped` event arrived last, on 13 April. By arrival order the status would be `shipped`, which is wrong. By `lsn` it is `completed`.
- The last event to arrive is not the newest change for 38 orders and 105 payments.

**Incremental compared with full refresh, after batch 2**

| Model | Rows | Differences |
|---|---|---|
| `int_orders_current` | 3,055 | 0 |
| `int_payments_current` | 3,633 | 0 |
| `fact_daily_revenue` | 120 | 0 |

We ignore `_loaded_at` in this comparison. The query for orders and payments is in [analyses/analyses_result.sql](analyses/analyses_result.sql).

## 5. What could break it

- If a load commits late with an older `_loaded_at`, we would skip its rows.
- If `lsn` values restart after a database move, we would ignore the new changes, because their `lsn` is lower than the one we already have.
- If the source adds a column, we have to add it to staging and run a full refresh, or set `on_schema_change`. Until then the new column is ignored.
- If we miss a daily customer export, we lose that history and a full refresh cannot bring it back. The pipeline still runs, but it could decrease confidence in the mart tables.
- If a customer export is partial, the snapshot would close customers who still exist.

The biggest risks are a schema change and an `lsn` restart. A schema change could stop the pipeline or lose data without any error, and an `lsn` restart would make us ignore new data. So every change in the data source should be aligned with the DE team before it happens.

## 6. Tests

- We check that keys are unique and not null.
- We check that order status, payment status and order event type have only allowed values.
- We check that `fact_daily_revenue` has one row per date and payment method.
- `assert_revenue_matches_finance` fails the build on any difference from Finance, except on 13 April.
- `warn_revenue_known_gap` shows the 13 April differences as a warning.

We fail the build when the result would be wrong, for example a duplicate key or a new difference from Finance. We only warn when the problem comes from the source data and we already know about it, so it stays visible but does not block the build.

**The two warnings after batch 2**

1. 3 orders point to customers who are not in the export.
2. The 4 known differences from Finance are on 13 April.

## 7. PII

- `dim_customers_history` has salted SHA-256 hashes for email and phone, and masked names.
- The salt comes from the `PII_SALT` environment variable, not from the code.
- Email and phone can identify one person directly, so we hash them. The same email always gives the same hash, so we can still compare or join records without seeing the real value.
- Names are PII too, but many people can share the same name. So we keep only the first letter, which helps us check a record when we track an issue.
- The raw values are still in `raw`, `staging` and `snapshots`. In production, we should restrict access to those schemas.

## 8. Differences from Finance

All differences are on 13 April 2018. Amounts are in dollars.

| Payment method | Orders (ours) | Orders (Finance) | Amount (ours) | Amount (Finance) | Amount difference |
|---|---|---|---|---|---|
| bank_transfer | 42 | 52 | 1,461 | 1,592 | -131 |
| coupon | 48 | 57 | 805 | 944 | -139 |
| credit_card | 240 | 279 | 7,862 | 9,086 | -1,224 |
| gift_card | 30 | 40 | 1,059 | 1,324 | -265 |
| **Total** | **360** | **428** | **11,187** | **12,946** | **-1,759** |

If an order is paid with two methods, it counts once in each row. So the order totals are the sums of the rows.

**Evidence**

- The raw payments feed has no events between 10:00 and 14:00 UTC, but order events continue during those hours.
- 83 payment IDs never appear in the raw data.
- 66 of the 67 orders created in that window (not counting deleted orders) have no payment.
- The Kafka offsets for payments have no hole.

**Most likely cause:** the payment events were lost before they reached Kafka. We cannot see the reason in the data.

**Suggested fix:** we ask the data source owner to re-send or re-snapshot the payments for that window. Then we load them and build again.

## 9. Assumptions

- We keep payments whose customer is missing (3 payments, 91.00), and our numbers match Finance with them included.
- We keep payments with a zero or negative amount.
- We leave out payments whose order is missing, because they have no order date.
- We apply the latest `is_test` value of a customer to all of their orders.

## 10. What we would add next

- An alert when a feed goes quiet for an hour. It would have caught the 13 April gap.
- A warning test for missing payment IDs. It would list the 83 missing IDs, so we know which payments to ask the data source owner for. It only warns, because PostgreSQL can also skip IDs, for example when a transaction is rolled back.
- The new `gateway` column in the payment models. We load it into `raw` but do not use it yet.
- Automatic builds and tests on each push.
