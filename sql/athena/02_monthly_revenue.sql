-- 2. Monthly revenue and month-on-month growth
SELECT order_month, orders, unique_customers, gross_revenue, net_revenue, net_revenue_growth_pct
FROM gold_monthly_revenue ORDER BY order_month;
