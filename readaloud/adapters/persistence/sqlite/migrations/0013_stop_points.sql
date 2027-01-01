-- 0013_stop_points: where translation stops, because an author's note follows (DESIGN_LOG D50). Like find/replace rules,
-- they are shared by everybody. None are made here, so nothing changes until somebody adds one.

CREATE TABLE stop_points (
    id TEXT PRIMARY KEY,
    work_id TEXT REFERENCES works(id),   -- NULL = every work
    text TEXT NOT NULL,                  -- what such a paragraph starts with
    created_by TEXT,                     -- user id, for the record
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
