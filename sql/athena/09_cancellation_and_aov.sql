-- 9 and 10. Cancellation percentage and average order value, overall
SELECT sum(orders) AS orders, sum(cancelled_orders) AS cancelled,
       round(100.0 * sum(cancelled_orders) / sum(orders), 2) AS cancellation_pct,
       round(sum(gross_revenue) / sum(orders), 2) AS avg_order_value
FROM gold_daily_sales;
