-- Roll a PostgreSQL database back from schema version 29 (job deadlines) to version 28.
-- docs/upgrading.md, "Migration 29 (job deadlines)". With the schema's name in place of {{schema}}:
--   sed 's/{{schema}}/conveyor/g' scripts/rollback/29-to-28.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- Stop every Conveyor process first and back up the data. One transaction: all of it, or nothing. It
-- LOSES every job's deadline, the queues' default deadlines and the batches' count of expired jobs
-- (counted as cancelled), and it turns expired jobs into cancelled ones (version 28 has no
-- `expired` state). The job.expired entries of the event log stay as history.
BEGIN;
UPDATE {{schema}}.batches SET jobs_cancelled = jobs_cancelled + jobs_expired;
ALTER TABLE {{schema}}.batches DROP COLUMN jobs_expired;
UPDATE {{schema}}.jobs SET state = 'cancelled' WHERE state = 'expired';
DROP INDEX {{schema}}.idx_jobs_expiring, {{schema}}.idx_jobs_expired, {{schema}}.idx_jobs_finished, {{schema}}.idx_jobs_retention;
CREATE INDEX idx_jobs_finished ON {{schema}}.jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'cancelled');
CREATE INDEX idx_jobs_retention ON {{schema}}.jobs (tenant_id, queue, state, finished_at, id) WHERE state IN ('completed', 'cancelled', 'dead');
ALTER TABLE {{schema}}.jobs DROP COLUMN expires_at, DROP COLUMN expire_after_ms;
ALTER TABLE {{schema}}.queues DROP COLUMN default_expire_after_ms;
DELETE FROM {{schema}}.schema_migrations WHERE version = 29;
COMMIT;
