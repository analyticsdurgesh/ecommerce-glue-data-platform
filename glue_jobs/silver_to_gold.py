"""Silver to Gold: business aggregates.

Every Gold table is rebuilt in full and swapped in with one atomic commit. Late and corrected orders can
change any past day, and lifetime metrics need the whole history anyway, so a rebuild is both simpler and
safer than patching. At this volume (500k orders) it is also cheap.

Revenue definitions, used everywhere:
  gross_revenue     order_total of every order placed (includes tax and shipping)
  cancelled_revenue order_total of CANCELLED orders
  returned_revenue  order_total of RETURNED orders, at full value even if the refund was partial
  net_revenue       gross - cancelled - returned
"""
from __future__ import annotations

import sys

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from etl_lib import iceberg
from etl_lib.audit import audited_run
from etl_lib.runtime import JobContext, base_parser, build_context, get_logger

log = get_logger("silver_to_gold")

UNKNOWN = "UNKNOWN"


def _count_if(cond: Column) -> Column:
    return F.sum(F.when(cond, 1).otherwise(0))


def _sum_if(cond: Column, value: str = "order_total") -> Column:
    return F.sum(F.when(cond, F.col(value)).otherwise(F.lit(0)))


def _pct(part: Column, whole: Column) -> Column:
    return F.round(100 * part / F.when(whole != 0, whole), 2)


def order_aggregates() -> list[Column]:
    status = F.col("order_status")
    return [
        F.count("*").alias("orders"),
        _count_if(status == "DELIVERED").alias("delivered_orders"),
        _count_if(status == "CANCELLED").alias("cancelled_orders"),
        _count_if(status == "RETURNED").alias("returned_orders"),
        F.sum("quantity").alias("units_sold"),
        F.sum("order_total").alias("gross_revenue"),
        _sum_if(status == "CANCELLED").alias("cancelled_revenue"),
        _sum_if(status == "RETURNED").alias("returned_revenue"),
        _sum_if(~status.isin("CANCELLED", "RETURNED")).alias("net_revenue"),
    ]


def with_ratios(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("avg_order_value", F.col("gross_revenue") / F.col("orders"))
        .withColumn("cancellation_pct", _pct(F.col("cancelled_orders"), F.col("orders")))
        .withColumn("return_pct", _pct(F.col("returned_orders"), F.col("orders")))
    )


def daily_sales(orders: DataFrame, payments: DataFrame) -> DataFrame:
    # Payments are reduced to one row per order BEFORE the join. Joining them directly would repeat an
    # order once per payment attempt and inflate revenue.
    paid = payments.select("order_id").distinct().withColumn("_paid", F.lit(1))
    return with_ratios(
        orders.join(paid, "order_id", "left")
        .groupBy("order_date")
        .agg(
            *order_aggregates(),
            F.countDistinct("customer_id").alias("unique_customers"),
            _count_if(F.col("_paid").isNull()).alias("orders_without_payment"),
        )
    )


def monthly_revenue(orders: DataFrame) -> DataFrame:
    # Built from orders, not from daily_sales: unique customers cannot be summed across days.
    df = with_ratios(
        orders.groupBy(F.trunc("order_date", "month").alias("order_month")).agg(
            *order_aggregates(), F.countDistinct("customer_id").alias("unique_customers")
        )
    )
    w = Window.orderBy("order_month")  # one row per month, so a single partition is fine
    df = df.withColumn("previous_month_net_revenue", F.lag("net_revenue").over(w))
    change = F.col("net_revenue") - F.col("previous_month_net_revenue")
    return df.withColumn("net_revenue_growth_pct", _pct(change, F.col("previous_month_net_revenue")))


def customer_analytics(orders: DataFrame, customers: DataFrame) -> DataFrame:
    agg = with_ratios(
        orders.groupBy("customer_id").agg(
            *order_aggregates(),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
        )
    )
    agg = (
        agg.withColumn("completed_orders", F.col("orders") - F.col("cancelled_orders") - F.col("returned_orders"))
        .withColumn("lifetime_value", F.col("net_revenue"))
        # Repeat means two or more orders that were not cancelled.
        .withColumn("is_repeat_customer", F.col("orders") - F.col("cancelled_orders") >= 2)
        # 1 = top quarter of buyers. One row per buyer, so a single-partition sort is small.
        .withColumn("value_quartile", F.ntile(4).over(Window.orderBy(F.col("net_revenue").desc(), "customer_id")))
    )
    attrs = customers.select("customer_id", "customer_segment", "city", "state", "customer_status")
    return agg.join(F.broadcast(attrs), "customer_id", "left")


def product_analytics(orders: DataFrame, products: DataFrame) -> DataFrame:
    agg = with_ratios(orders.groupBy("product_id").agg(*order_aggregates()))
    attrs = products.select("product_id", "product_name", "category", "subcategory", "brand")
    df = agg.join(F.broadcast(attrs), "product_id", "left").fillna(
        UNKNOWN, ["product_name", "category", "subcategory", "brand"]
    )
    by_revenue = [F.col("net_revenue").desc(), F.col("product_id")]
    return df.withColumn("revenue_rank", F.row_number().over(Window.orderBy(*by_revenue))).withColumn(
        "category_revenue_rank", F.row_number().over(Window.partitionBy("category").orderBy(*by_revenue))
    )


def seller_analytics(orders: DataFrame, sellers: DataFrame) -> DataFrame:
    on_time = F.col("delivery_date") <= F.col("promised_delivery_date")
    agg = with_ratios(
        orders.fillna(UNKNOWN, ["seller_id"])
        .groupBy("seller_id")
        .agg(
            *order_aggregates(),
            F.countDistinct("product_id").alias("products_sold"),
            _count_if(on_time).alias("_on_time"),
            F.count("delivery_date").alias("_delivered"),
        )
    ).withColumn("on_time_delivery_pct", _pct(F.col("_on_time"), F.col("_delivered")))
    attrs = sellers.select(
        "seller_id", "seller_name", "seller_category", "seller_state", "seller_rating", "seller_status"
    )
    df = agg.join(F.broadcast(attrs), "seller_id", "left").fillna(UNKNOWN, ["seller_name", "seller_category"])
    w = Window.orderBy(F.col("net_revenue").desc(), "seller_id")
    return df.withColumn("revenue_rank", F.row_number().over(w))


def payment_analytics(payments: DataFrame) -> DataFrame:
    status = F.col("payment_status")
    settled = status.isin("SUCCESS", "REFUNDED", "PARTIALLY_REFUNDED")  # refunded money was collected first
    df = payments.groupBy(
        F.trunc("transaction_date", "month").alias("payment_month"), "payment_method"
    ).agg(
        F.count("*").alias("payments"),
        _count_if(settled).alias("settled_payments"),
        _count_if(status == "FAILED").alias("failed_payments"),
        _count_if(status == "PENDING").alias("pending_payments"),
        _count_if(status == "CANCELLED").alias("cancelled_payments"),
        _sum_if(settled, "transaction_amount").alias("collected_amount"),
        _count_if(status == "REFUNDED").alias("refunded_payments"),
        _count_if(status == "PARTIALLY_REFUNDED").alias("partially_refunded_payments"),
        F.sum("refund_amount").alias("refund_amount"),
    )
    # Success rate covers decided attempts only. PENDING and CANCELLED (unpaid COD) are excluded.
    decided = F.col("settled_payments") + F.col("failed_payments")
    return df.withColumn("success_rate_pct", _pct(F.col("settled_payments"), decided)).withColumn(
        "refund_pct_of_collected", _pct(F.col("refund_amount"), F.col("collected_amount"))
    )


def run(ctx: JobContext, maintenance: bool = False) -> dict:
    iceberg.ensure_tables(ctx, ("gold_", "audit_"))
    with audited_run(ctx) as details:
        silver = {e: ctx.spark.table(ctx.table(f"silver_{e}")) for e in
                  ("orders", "payments", "customers", "products", "sellers")}
        source_orders = silver["orders"].count()  # answered from Iceberg metadata, no scan
        if source_orders == 0:
            raise RuntimeError("silver_orders is empty. Refusing to overwrite Gold with nothing.")
        orders = silver["orders"].select(
            "order_id", "customer_id", "product_id", "seller_id", "order_status", "quantity", "order_total",
            "order_date", "delivery_date", "promised_delivery_date",
        ).cache()  # read by five of the six aggregates
        outputs = {
            "gold_daily_sales": daily_sales(orders, silver["payments"]),
            "gold_monthly_revenue": monthly_revenue(orders),
            "gold_customer_analytics": customer_analytics(orders, silver["customers"]),
            "gold_product_analytics": product_analytics(orders, silver["products"]),
            "gold_seller_analytics": seller_analytics(orders, silver["sellers"]),
            "gold_payment_analytics": payment_analytics(silver["payments"]),
        }
        for table, df in outputs.items():
            iceberg.overwrite(ctx, df.coalesce(1), table)  # each table is far below one 128 MB file
            written = ctx.spark.table(ctx.table(table))
            details[table] = written.count()
            if "orders" in written.columns:
                total = written.agg(F.sum("orders")).first()[0]
                if total != source_orders:  # a fan-out or a dropped row shows up here
                    raise RuntimeError(f"{table} counts {total} orders, Silver has {source_orders}")
            log.info("%s: %s rows", table, details[table])
        details["source_orders"] = source_orders
        orders.unpersist()
        if maintenance:
            iceberg.maintain(ctx, list(outputs))
    return details


def main(argv: list[str]) -> None:
    p = base_parser()
    p.add_argument("--RUN_MAINTENANCE", choices=["true", "false"], default="false")
    args, _ = p.parse_known_args(argv)
    run(build_context(args), args.RUN_MAINTENANCE == "true")


if __name__ == "__main__":
    main(sys.argv[1:])
