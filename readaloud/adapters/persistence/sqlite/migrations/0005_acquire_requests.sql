-- 0005_acquire_requests: what the acquire pool still has to fetch, per work (step 9, DESIGN_LOG D8).
-- One row per work. 'remaining' counts down as chapters are stored (committed after each one),
-- so a restart resumes where it stopped; NULL means 'until the last chapter'. Never deletes sections.

CREATE TABLE acquire_requests (
    work_id TEXT PRIMARY KEY REFERENCES works(id),
    remaining INTEGER,                    -- NULL = no limit
    start_url TEXT,                       -- where to start if the work has no sections yet
    requested_by TEXT,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done', 'failed')),
    fetched INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    compat_job_id TEXT,                   -- the old API's whole-novel scrape job to keep updated
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
