"""Explicit contracts: raw CSV headers, and Iceberg table definitions."""
from __future__ import annotations

from pyspark.sql.types import StringType, StructField, StructType

# Parents first. Orders are checked against the three dimensions, payments against orders.
ENTITY_ORDER = ["sellers", "customers", "products", "orders", "payments"]

RAW_COLUMNS = {
    "orders": [
        "order_id", "customer_id", "product_id", "seller_id", "order_status", "quantity", "unit_price",
        "discount", "tax", "shipping_cost", "payment_method", "order_date", "order_updated_at",
        "delivery_date", "promised_delivery_date", "shipping_address_id", "created_at", "updated_at",
        "ingestion_timestamp", "record_version",
    ],
    "payments": [
        "payment_id", "order_id", "customer_id", "payment_method", "transaction_amount", "payment_status",
        "transaction_timestamp", "refund_amount", "transaction_reference", "created_at", "updated_at",
        "ingestion_timestamp", "record_version",
    ],
    "customers": [
        "customer_id", "customer_name", "email", "phone", "city", "state", "country", "customer_segment",
        "registration_date", "customer_status", "created_at", "updated_at", "ingestion_timestamp",
        "record_version",
    ],
    "products": [
        "product_id", "product_name", "category", "subcategory", "brand", "cost_price", "selling_price",
        "inventory_quantity", "product_status", "created_at", "updated_at", "ingestion_timestamp",
        "record_version",
    ],
    "sellers": [
        "seller_id", "seller_name", "seller_category", "seller_city", "seller_state", "seller_rating",
        "seller_registration_date", "seller_status", "created_at", "updated_at", "ingestion_timestamp",
        "record_version",
    ],
}


def raw_schema(entity: str) -> StructType:
    """Every column is read as a string, so a bad value is quarantined instead of silently nulled."""
    cols = RAW_COLUMNS[entity] + ["_corrupt_record"]
    return StructType([StructField(c, StringType(), True) for c in cols])


_LINEAGE = """
  created_at timestamp, updated_at timestamp, ingestion_timestamp timestamp, record_version int,
  is_late_arriving boolean, dq_warnings array<string>, etl_run_id string, etl_processed_at timestamp"""

# table -> (columns, partitioning, folder under the lake root)
TABLES: dict[str, tuple[str, str, str]] = {
    "silver_orders": (
        """order_id string, customer_id string, product_id string, seller_id string, order_status string,
  quantity int, unit_price decimal(12,2), discount decimal(12,2), tax decimal(12,2),
  shipping_cost decimal(12,2), order_total decimal(14,2), payment_method string, order_ts timestamp,
  order_date date, delivery_date date, promised_delivery_date date, shipping_address_id string,"""
        + _LINEAGE,
        "months(order_date)",
        "silver/orders",
    ),
    "silver_payments": (
        """payment_id string, order_id string, customer_id string, payment_method string,
  transaction_amount decimal(14,2), payment_status string, transaction_ts timestamp,
  transaction_date date, refund_amount decimal(14,2), transaction_reference string,"""
        + _LINEAGE,
        "months(transaction_date)",
        "silver/payments",
    ),
    "silver_customers": (
        """customer_id string, customer_name string, email string, is_email_valid boolean, phone string,
  city string, state string, country string, customer_segment string, registration_date date,
  customer_status string,"""
        + _LINEAGE,
        "",
        "silver/customers",
    ),
    "silver_products": (
        """product_id string, product_name string, category string, subcategory string, brand string,
  cost_price decimal(12,2), selling_price decimal(12,2), inventory_quantity int, product_status string,"""
        + _LINEAGE,
        "",
        "silver/products",
    ),
    "silver_sellers": (
        """seller_id string, seller_name string, seller_category string, seller_city string,
  seller_state string, seller_rating decimal(3,1), seller_registration_date date, seller_status string,"""
        + _LINEAGE,
        "",
        "silver/sellers",
    ),
    "audit_pipeline_runs": (
        """run_id string, job_name string, status string, started_at timestamp, ended_at timestamp,
  duration_seconds double, details string, error_message string""",
        "",
        "audit/pipeline_runs",
    ),
    "audit_dq_results": (
        """run_id string, entity string, source_records bigint, retried_records bigint, valid_records bigint,
  invalid_records bigint, duplicate_records bigint, superseded_records bigint, warning_records bigint,
  late_arriving_records bigint, rejection_pct double, rejection_reasons map<string,bigint>,
  warning_reasons map<string,bigint>, files_processed int, processed_at timestamp""",
        "",
        "audit/dq_results",
    ),
    "audit_processed_files": (
        """entity string, file_path string, size_bytes bigint, modified_ms bigint, run_id string,
  processed_at timestamp""",
        "",
        "audit/processed_files",
    ),
    "gold_daily_sales": (
        """order_date date, orders bigint, delivered_orders bigint, cancelled_orders bigint,
  returned_orders bigint, units_sold bigint, unique_customers bigint, gross_revenue decimal(18,2),
  cancelled_revenue decimal(18,2), returned_revenue decimal(18,2), net_revenue decimal(18,2),
  avg_order_value decimal(14,2), cancellation_pct double, orders_without_payment bigint""",
        "",
        "gold/daily_sales",
    ),
    "gold_monthly_revenue": (
        """order_month date, orders bigint, unique_customers bigint, gross_revenue decimal(18,2),
  net_revenue decimal(18,2), avg_order_value decimal(14,2), cancellation_pct double,
  previous_month_net_revenue decimal(18,2), net_revenue_growth_pct double""",
        "",
        "gold/monthly_revenue",
    ),
    "gold_customer_analytics": (
        """customer_id string, customer_segment string, city string, state string, customer_status string,
  orders bigint, completed_orders bigint, cancelled_orders bigint, returned_orders bigint,
  lifetime_value decimal(18,2), avg_order_value decimal(14,2), first_order_date date,
  last_order_date date, is_repeat_customer boolean, value_quartile int""",
        "",
        "gold/customer_analytics",
    ),
    "gold_product_analytics": (
        """product_id string, product_name string, category string, subcategory string, brand string,
  orders bigint, units_sold bigint, gross_revenue decimal(18,2), net_revenue decimal(18,2),
  return_pct double, cancellation_pct double, revenue_rank int, category_revenue_rank int""",
        "",
        "gold/product_analytics",
    ),
    "gold_seller_analytics": (
        """seller_id string, seller_name string, seller_category string, seller_state string,
  seller_rating decimal(3,1), seller_status string, orders bigint, products_sold bigint,
  gross_revenue decimal(18,2), net_revenue decimal(18,2), cancellation_pct double, return_pct double,
  on_time_delivery_pct double, revenue_rank int""",
        "",
        "gold/seller_analytics",
    ),
    "gold_payment_analytics": (
        """payment_month date, payment_method string, payments bigint, settled_payments bigint,
  failed_payments bigint, pending_payments bigint, cancelled_payments bigint, success_rate_pct double,
  collected_amount decimal(18,2), refunded_payments bigint, partially_refunded_payments bigint,
  refund_amount decimal(18,2), refund_pct_of_collected double""",
        "",
        "gold/payment_analytics",
    ),
}

for _e in ENTITY_ORDER:
    TABLES[f"quarantine_{_e}"] = (
        """record_hash string, business_key string, record_version string, rejection_reasons array<string>,
  is_retryable boolean, status string, attempts int, raw_record string, first_run_id string,
  last_run_id string, first_quarantined_at timestamp, last_evaluated_at timestamp""",
        "",
        f"quarantine/{_e}",
    )
