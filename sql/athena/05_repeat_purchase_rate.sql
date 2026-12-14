-- 5. Repeat purchase rate: buyers with two or more non-cancelled orders / buyers with at least one
SELECT count_if(orders - cancelled_orders >= 1) AS buyers, count_if(is_repeat_customer) AS repeat_buyers,
       round(100.0 * count_if(is_repeat_customer) / count_if(orders - cancelled_orders >= 1), 2) AS repeat_purchase_rate_pct
FROM gold_customer_analytics;
