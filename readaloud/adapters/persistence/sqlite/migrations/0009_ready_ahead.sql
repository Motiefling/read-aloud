-- 0009_ready_ahead: how many chapters each listener wants ready ahead of them (DESIGN_LOG D42).
-- A work without a row here is made to the end, as before, so nothing changes for the works that exist.

CREATE TABLE ready_ahead (
    entry_id TEXT PRIMARY KEY REFERENCES library_entries(id),
    keep INTEGER CHECK (keep > 0),       -- chapters to keep ready; NULL = the whole work
    paused INTEGER NOT NULL DEFAULT 0,
    first INTEGER NOT NULL,              -- the ordinals to make now, first to through
    through INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);

-- The few chapters somebody asked for by themselves go before everything else, and every lease looks for them.
CREATE INDEX idx_jobs_asked ON jobs(pool) WHERE state = 'pending' AND priority_hint > 0;
