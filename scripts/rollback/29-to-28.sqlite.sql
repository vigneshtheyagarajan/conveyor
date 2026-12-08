-- Roll a SQLite database back from schema version 29 (job deadlines) to version 28.
-- docs/upgrading.md, "Migration 29 (job deadlines)". Stop every Conveyor process first and back up
-- the data. One transaction: all of it, or nothing. It LOSES every job's deadline, the queues'
-- default deadlines and the batches' count of expired jobs (counted as cancelled), and it turns
-- expired jobs into cancelled ones (version 28 has no `expired` state). The job.expired entries of
-- the event log stay as history.
BEGIN IMMEDIATE;
UPDATE batches SET jobs_cancelled = jobs_cancelled + jobs_expired;
ALTER TABLE batches DROP COLUMN jobs_expired;
UPDATE jobs SET state = 'cancelled' WHERE state = 'expired';
DROP INDEX idx_jobs_expiring;
DROP INDEX idx_jobs_expired;
DROP INDEX idx_jobs_finished;
CREATE INDEX idx_jobs_finished ON jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'cancelled');
DROP INDEX idx_jobs_retention;
CREATE INDEX idx_jobs_retention ON jobs (tenant_id, queue, state, finished_at, id) WHERE state IN ('completed', 'cancelled', 'dead');
ALTER TABLE jobs DROP COLUMN expires_at;
ALTER TABLE jobs DROP COLUMN expire_after_ms;
ALTER TABLE queues DROP COLUMN default_expire_after_ms;
DELETE FROM schema_migrations WHERE version = 29;
PRAGMA user_version = 28;
COMMIT;
