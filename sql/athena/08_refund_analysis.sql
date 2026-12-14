-- 8. Refunds by month
SELECT payment_month, sum(refunded_payments) AS full_refunds, sum(partially_refunded_payments) AS partial_refunds,
       sum(refund_amount) AS refunded, round(100.0 * sum(refund_amount) / sum(collected_amount), 2) AS refund_pct_of_collected
FROM gold_payment_analytics GROUP BY payment_month ORDER BY payment_month;
