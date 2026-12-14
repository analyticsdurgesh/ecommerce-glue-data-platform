-- 7. Payment success rate by method. Pending and unpaid COD are excluded from the denominator.
SELECT payment_method, sum(payments) AS payments, sum(settled_payments) AS settled, sum(failed_payments) AS failed,
       round(100.0 * sum(settled_payments) / (sum(settled_payments) + sum(failed_payments)), 2) AS success_rate_pct
FROM gold_payment_analytics GROUP BY payment_method ORDER BY success_rate_pct DESC;
