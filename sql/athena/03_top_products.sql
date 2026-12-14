-- 3. Top 20 products by net revenue
SELECT revenue_rank, product_name, category, brand, units_sold, net_revenue, return_pct
FROM gold_product_analytics WHERE revenue_rank <= 20 ORDER BY revenue_rank;
