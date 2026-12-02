ALTER TABLE job_outbox DROP CONSTRAINT job_outbox_job_id_key;
ALTER TABLE job_outbox
    ADD COLUMN event_type TEXT NOT NULL DEFAULT 'enqueue',
    ADD COLUMN execution_attempt INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN original_message_id TEXT,
    ADD COLUMN execution_error TEXT,
    ADD CONSTRAINT job_outbox_event_type_check CHECK (event_type IN ('enqueue', 'retry', 'dead_letter')),
    ADD CONSTRAINT job_outbox_event_unique UNIQUE (job_id, event_type, execution_attempt);

-- Recover retry schedules created before this migration.
INSERT INTO job_outbox (job_id, event_type, execution_attempt, next_attempt_at)
SELECT id, 'retry', attempts, COALESCE(next_attempt_at, NOW())
FROM jobs WHERE status = 'retrying'
ON CONFLICT (job_id, event_type, execution_attempt) DO NOTHING;
