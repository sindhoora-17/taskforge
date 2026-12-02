DROP TRIGGER jobs_record_event ON jobs;
DROP FUNCTION record_job_event();
DROP TABLE job_events;
DROP INDEX jobs_status_history_idx;
DROP INDEX jobs_history_idx;
