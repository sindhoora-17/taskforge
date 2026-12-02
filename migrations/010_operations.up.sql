CREATE TABLE worker_registry (
    id TEXT PRIMARY KEY,
    capacity INTEGER NOT NULL CHECK (capacity > 0),
    active INTEGER NOT NULL CHECK (active >= 0),
    state TEXT NOT NULL CHECK (state IN ('online','draining','stopped')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX worker_registry_seen_idx ON worker_registry(last_seen DESC);
ALTER TABLE jobs ADD COLUMN redriven_from UUID REFERENCES jobs(id);
CREATE UNIQUE INDEX jobs_one_redrive_idx ON jobs(redriven_from) WHERE redriven_from IS NOT NULL;
