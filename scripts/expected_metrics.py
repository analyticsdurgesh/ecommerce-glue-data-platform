"""Recompute the headline numbers from the raw CSVs with DuckDB.

This is a second, independent implementation of the business rules. It shares no code with the Spark jobs,
so agreement between the two is evidence that both are right.
"""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb

_SQL = """
CREATE TABLE ord AS
WITH r AS (
  SELECT order_id, customer_id, product_id, seller_id, order_status, record_version::int AS v,
         updated_at, quantity::int AS q,
         (quantity::int * unit_price::decimal(14,2) - discount::decimal(14,2) + tax::decimal(14,2)
            + shipping_cost::decimal(14,2))::decimal(14,2) AS total,
         unit_price::decimal(14,2) AS up, ingestion_timestamp::timestamp AS ing,
         coalesce(
           CASE WHEN regexp_full_match(order_date, '[0-9]{{13}}') THEN make_timestamp(order_date::bigint * 1000) END,
           try_strptime(order_date, ['%Y-%m-%d %H:%M:%S', '%Y/%m/%d %H:%M:%S', '%Y-%m-%dT%H:%M:%SZ',
                                     '%d/%m/%Y %H:%M', '%m-%d-%Y %H:%M:%S', '%d-%b-%Y %I:%M %p'])) AS ots
  FROM orders)
SELECT order_id, order_status, total, q, ots::date AS d FROM r
WHERE q > 0 AND up >= 0 AND ots IS NOT NULL AND ots <= ing
  AND order_status IN ('PLACED','SHIPPED','DELIVERED','CANCELLED','RETURNED')
  AND customer_id IN (SELECT customer_id FROM customers)
  AND product_id IN (SELECT product_id FROM products)
  AND (seller_id IS NULL OR seller_id IN (SELECT seller_id FROM sellers))
QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY v DESC) = 1;

CREATE TABLE pay AS
WITH r AS (
  SELECT p.payment_id, p.order_id, p.payment_status, p.record_version::int AS v, p.transaction_reference,
         try_cast(p.transaction_amount AS decimal(14,2)) AS amt, p.refund_amount::decimal(14,2) AS refund, o.total
  FROM payments p JOIN ord o USING (order_id)),
good AS (SELECT *, min(payment_id) OVER (PARTITION BY order_id, transaction_reference) AS original
         FROM r WHERE amt > 0 AND abs(amt - total) <= 0.02)
SELECT * FROM good WHERE payment_id = original
QUALIFY row_number() OVER (PARTITION BY payment_id ORDER BY v DESC) = 1;
"""

_METRICS = """
SELECT (SELECT count(*) FROM ord)                                                     AS orders,
       (SELECT sum(total) FROM ord)                                                   AS gross_revenue,
       (SELECT sum(total) FROM ord WHERE order_status NOT IN ('CANCELLED','RETURNED')) AS net_revenue,
       (SELECT count(*) FROM ord WHERE order_status = 'CANCELLED')                    AS cancelled_orders,
       (SELECT sum(q) FROM ord)                                                       AS units_sold,
       (SELECT count(*) FROM ord WHERE order_id NOT IN (SELECT order_id FROM pay))    AS orders_without_payment,
       (SELECT count(*) FROM pay)                                                     AS payments,
       (SELECT count(*) FROM pay WHERE payment_status IN ('SUCCESS','REFUNDED','PARTIALLY_REFUNDED')) AS settled,
       (SELECT count(*) FROM pay WHERE payment_status = 'FAILED')                     AS failed,
       (SELECT sum(refund) FROM pay)                                                  AS refund_amount
"""

# The same metrics read back from Gold. Works in Athena and in Spark SQL.
GOLD_SQL = """
SELECT d.orders, d.gross_revenue, d.net_revenue, d.cancelled_orders, d.units_sold, d.orders_without_payment,
       p.payments, p.settled, p.failed, p.refund_amount
FROM (SELECT sum(orders) orders, sum(gross_revenue) gross_revenue, sum(net_revenue) net_revenue,
             sum(cancelled_orders) cancelled_orders, sum(units_sold) units_sold,
             sum(orders_without_payment) orders_without_payment FROM {db}gold_daily_sales) d
CROSS JOIN (SELECT sum(payments) payments, sum(settled_payments) settled, sum(failed_payments) failed,
             sum(refund_amount) refund_amount FROM {db}gold_payment_analytics) p
"""


def expected(raw: Path, upto: str = "") -> dict[str, str]:
    con = duckdb.connect()
    where = f"WHERE ingestion_date <= '{upto}'" if upto else ""
    for e in ("orders", "payments", "customers", "products", "sellers"):
        con.execute(
            f"CREATE TABLE {e} AS SELECT * FROM read_csv('{raw}/{e}/*/*.csv', all_varchar=true, header=true, "
            f"hive_partitioning=true, hive_types_autocast=false) {where}"
        )
    con.execute(_SQL.format())
    cur = con.execute(_METRICS)
    return dict(zip([c[0] for c in cur.description], (str(v) for v in cur.fetchone())))


if __name__ == "__main__":
    for k, v in expected(Path(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else "").items():
        print(f"{k:<24}{v}")
