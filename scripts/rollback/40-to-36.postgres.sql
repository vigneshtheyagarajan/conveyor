-- Roll a PostgreSQL database back from schema version 40 (job logs) to version 36.
-- docs/upgrading.md, "The job log migrations (37 to 40)". With the schema's name in place of {{schema}}:
--   sed 's/{{schema}}/conveyor/g' scripts/rollback/40-to-36.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- Stop every Conveyor process first and back up the data. One transaction: all of it, or nothing. It
-- LOSES every job log line (job_logs), each attempt's counters, the tenants' usage counters and the
-- tenants' own job log caps. The jobs are untouched. The tenant.log_caps events of the event log stay
-- as history (version 36 never reads them).
BEGIN;
DROP TABLE {{schema}}.job_logs;
DROP TABLE {{schema}}.job_log_attempts;
DROP TABLE {{schema}}.job_log_usage;
DROP FUNCTION {{schema}}.job_logs_append_only();
DROP FUNCTION {{schema}}.job_logs_counted();
DROP FUNCTION {{schema}}.job_log_attempts_released();
DROP FUNCTION {{schema}}.job_log_attempts_pruned();
DROP FUNCTION {{schema}}.job_log_attempts_dropped();
DROP INDEX {{schema}}.idx_jobs_ended;
ALTER TABLE {{schema}}.tenants
  DROP COLUMN job_log_max_line_bytes,
  DROP COLUMN job_log_max_attempt_bytes,
  DROP COLUMN job_log_max_job_bytes,
  DROP COLUMN job_log_max_tenant_bytes;
DELETE FROM {{schema}}.schema_migrations WHERE version IN (37, 38, 39, 40);
COMMIT;
