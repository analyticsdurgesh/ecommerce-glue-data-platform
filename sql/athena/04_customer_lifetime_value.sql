-- 4. Lifetime value by customer quartile (1 = highest value)
SELECT value_quartile, count(*) AS customers, round(avg(lifetime_value), 2) AS avg_lifetime_value,
       sum(lifetime_value) AS total_value, round(100.0 * sum(lifetime_value) / sum(sum(lifetime_value)) OVER (), 2) AS share_pct
FROM gold_customer_analytics GROUP BY value_quartile ORDER BY value_quartile;
