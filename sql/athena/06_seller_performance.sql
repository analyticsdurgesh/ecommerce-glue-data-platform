-- 6. Top 20 sellers by net revenue, with service quality
SELECT revenue_rank, seller_name, seller_category, seller_rating, orders, net_revenue, on_time_delivery_pct, return_pct
FROM gold_seller_analytics WHERE revenue_rank <= 20 ORDER BY revenue_rank;
