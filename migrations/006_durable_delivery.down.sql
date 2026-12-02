-- Rolling back discards retry/dead-letter delivery records; drain them first.
DELETE FROM job_outbox WHERE event_type <> 'enqueue';
ALTER TABLE job_outbox DROP CONSTRAINT job_outbox_event_unique;
ALTER TABLE job_outbox DROP CONSTRAINT job_outbox_event_type_check;
ALTER TABLE job_outbox DROP COLUMN event_type, DROP COLUMN execution_attempt,
    DROP COLUMN original_message_id, DROP COLUMN execution_error;
ALTER TABLE job_outbox ADD CONSTRAINT job_outbox_job_id_key UNIQUE (job_id);
