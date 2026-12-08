-- Roll a SQLite database back from schema version 40 (job logs) to version 36.
-- docs/upgrading.md, "The job log migrations (37 to 40)". Stop every Conveyor process first and back up
-- the data. One transaction: all of it, or nothing. It LOSES every job log line (job_logs), each
-- attempt's counters, the tenants' usage counters and the tenants' own job log caps. The jobs are
-- untouched. The tenant.log_caps events of the event log stay as history (version 36 never reads them).
BEGIN IMMEDIATE;
DROP TABLE job_logs;
DROP TABLE job_log_attempts;
DROP TABLE job_log_usage;
DROP INDEX idx_jobs_ended;
ALTER TABLE tenants DROP COLUMN job_log_max_tenant_bytes;
ALTER TABLE tenants DROP COLUMN job_log_max_job_bytes;
ALTER TABLE tenants DROP COLUMN job_log_max_attempt_bytes;
ALTER TABLE tenants DROP COLUMN job_log_max_line_bytes;
DELETE FROM schema_migrations WHERE version IN (37, 38, 39, 40);
PRAGMA user_version = 36;
COMMIT;
