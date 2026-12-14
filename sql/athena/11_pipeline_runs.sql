-- Audit trail of job runs
SELECT started_at, job_name, status, round(duration_seconds) AS seconds, error_message
FROM audit_pipeline_runs ORDER BY started_at DESC LIMIT 20;
