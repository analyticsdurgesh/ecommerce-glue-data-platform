-- 1. Daily sales, most recent 30 days
SELECT order_date, orders, units_sold, unique_customers, gross_revenue, net_revenue, avg_order_value, cancellation_pct
FROM gold_daily_sales ORDER BY order_date DESC LIMIT 30;
