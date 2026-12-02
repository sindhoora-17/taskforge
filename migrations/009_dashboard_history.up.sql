CREATE INDEX jobs_history_idx ON jobs (created_at DESC, id DESC);
CREATE INDEX jobs_status_history_idx ON jobs (status, created_at DESC, id DESC);
CREATE TABLE job_events (
    id BIGSERIAL PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    status TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    error TEXT,
    next_attempt_at TIMESTAMPTZ
);
CREATE INDEX job_events_job_idx ON job_events(job_id,id);
CREATE FUNCTION record_job_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO job_events(job_id,status,attempt,occurred_at,error,next_attempt_at)
        VALUES(NEW.id,NEW.status,NEW.attempts,NEW.updated_at,NEW.last_error,NEW.next_attempt_at);
    ELSIF NEW.status IS DISTINCT FROM OLD.status OR NEW.attempts IS DISTINCT FROM OLD.attempts THEN
        INSERT INTO job_events(job_id,status,attempt,occurred_at,error,next_attempt_at)
        VALUES(NEW.id,NEW.status,NEW.attempts,NEW.updated_at,NEW.last_error,NEW.next_attempt_at);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER jobs_record_event AFTER INSERT OR UPDATE ON jobs
FOR EACH ROW EXECUTE FUNCTION record_job_event();
