-- Data quality report: one row per entity and run, newest first
SELECT processed_at, entity, source_records, valid_records, invalid_records, duplicate_records, retried_records,
       late_arriving_records, round(rejection_pct, 2) AS rejection_pct, rejection_reasons, warning_reasons
FROM audit_dq_results ORDER BY processed_at DESC LIMIT 25;
