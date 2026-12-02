ALTER TABLE jobs
    ADD COLUMN idempotency_key TEXT,
    ADD CONSTRAINT jobs_idempotency_key_unique UNIQUE (idempotency_key),
    ADD CONSTRAINT jobs_idempotency_key_length CHECK (idempotency_key IS NULL OR length(idempotency_key) BETWEEN 1 AND 128);
