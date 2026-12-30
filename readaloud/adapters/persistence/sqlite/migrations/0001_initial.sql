-- 0001_initial: the new schema, created empty. Proposal section 5, with three additions
-- (see DESIGN_LOG D2): soft-delete columns, sections.number, and transitional compat_*
-- tables that only the old-API compatibility layer uses (dropped at cutover, step 14/15).
-- Timestamps are UTC text 'YYYY-MM-DD HH:MM:SS'.

-- ---------- Content: stored once, shared by every user ----------
CREATE TABLE works (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    original_title TEXT,
    author TEXT,
    source_lang TEXT NOT NULL,
    target_lang TEXT NOT NULL DEFAULT 'en',
    kind TEXT NOT NULL,
    cover_key TEXT,
    acquire_state TEXT NOT NULL DEFAULT 'pending'
        CHECK (acquire_state IN ('pending', 'active', 'done', 'failed')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    removed_at TEXT                      -- soft delete; rules may still point here
);

CREATE TABLE work_sources (
    work_id TEXT NOT NULL REFERENCES works(id),
    source TEXT NOT NULL,
    identity TEXT NOT NULL,
    added_url TEXT,
    PRIMARY KEY (source, identity)
);
CREATE INDEX idx_work_sources_work ON work_sources(work_id);

CREATE TABLE sections (
    id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL REFERENCES works(id),
    ordinal INTEGER NOT NULL,            -- reading order 1..n
    number INTEGER,                      -- the source's chapter number, if it has one
    label TEXT,
    title TEXT,
    title_translated TEXT,
    source_ref TEXT,
    created_at TEXT NOT NULL,
    removed_at TEXT,                     -- soft delete: notes/listened marks keep their anchor
    UNIQUE (work_id, ordinal)
);
CREATE UNIQUE INDEX idx_sections_live_number ON sections(work_id, number)
    WHERE removed_at IS NULL AND number IS NOT NULL;

CREATE TABLE stage_records (
    section_id TEXT NOT NULL REFERENCES sections(id),
    stage TEXT NOT NULL CHECK (stage IN ('acquire', 'normalize', 'translate', 'speech_prep', 'validate')),
    state TEXT NOT NULL CHECK (state IN ('done', 'failed', 'skipped')),
    input_hash TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    output_hash TEXT,
    output_key TEXT,                     -- storage key of the output (section JSON or legacy file)
    detail TEXT,                         -- JSON
    updated_at TEXT NOT NULL,
    PRIMARY KEY (section_id, stage)
);
CREATE INDEX idx_stage_records_by_stage ON stage_records(stage, section_id, state);   -- status scans

CREATE TABLE voice_presets (
    hash TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    body TEXT NOT NULL,                  -- VoicePreset JSON
    created_at TEXT NOT NULL
);

CREATE TABLE renders (
    section_id TEXT NOT NULL REFERENCES sections(id),
    preset_hash TEXT NOT NULL REFERENCES voice_presets(hash),
    input_hash TEXT NOT NULL,
    audio_key TEXT,                      -- NULL only for legacy rows marked audio_ready without a file
    duration_s REAL,
    bytes INTEGER,
    alignment TEXT NOT NULL CHECK (alignment IN ('full', 'none')),
    created_at TEXT NOT NULL,
    PRIMARY KEY (section_id, preset_hash)
);

CREATE TABLE replacement_rules (
    id TEXT PRIMARY KEY,
    stage TEXT NOT NULL CHECK (stage IN ('translate', 'speech_prep')),
    work_id TEXT REFERENCES works(id),   -- NULL = global
    find_text TEXT NOT NULL,
    replace_text TEXT NOT NULL,
    created_by TEXT,                     -- user id, for the record; rules stay shared
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX idx_rules_scope ON replacement_rules(stage, work_id);

-- ---------- People and their libraries ----------
CREATE TABLE users (
    id TEXT PRIMARY KEY,
    display_name TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE library_entries (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id),
    work_id TEXT NOT NULL REFERENCES works(id),
    preset_hash TEXT REFERENCES voice_presets(hash),
    added_at TEXT NOT NULL,
    UNIQUE (user_id, work_id)
);
CREATE INDEX idx_entries_work ON library_entries(work_id);

CREATE TABLE entry_tags (
    entry_id TEXT NOT NULL REFERENCES library_entries(id),
    tag TEXT NOT NULL,
    PRIMARY KEY (entry_id, tag)
);

CREATE TABLE listened_sections (
    entry_id TEXT NOT NULL REFERENCES library_entries(id),
    section_id TEXT NOT NULL REFERENCES sections(id),
    listened_at TEXT NOT NULL,
    PRIMARY KEY (entry_id, section_id)
);

CREATE TABLE progress (
    entry_id TEXT PRIMARY KEY REFERENCES library_entries(id),
    section_id TEXT NOT NULL REFERENCES sections(id),
    position_s REAL NOT NULL DEFAULT 0,
    block_id TEXT,
    speed REAL NOT NULL DEFAULT 2.0,
    updated_at TEXT NOT NULL
);

CREATE TABLE notes (
    id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL REFERENCES works(id),
    section_id TEXT REFERENCES sections(id),   -- NULL = book note
    block_id TEXT,
    author_id TEXT NOT NULL REFERENCES users(id),
    title TEXT NOT NULL DEFAULT '',
    body TEXT NOT NULL DEFAULT '',
    shared INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX idx_notes_work ON notes(work_id);

CREATE TABLE user_settings (
    user_id TEXT NOT NULL REFERENCES users(id),
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (user_id, key)
);

-- ---------- Work queue ----------
CREATE TABLE queue_order (
    work_id TEXT PRIMARY KEY REFERENCES works(id),
    position INTEGER NOT NULL UNIQUE,    -- UNIQUE: no two works share a position (phase 0 bug 6)
    paused INTEGER NOT NULL DEFAULT 0,
    requested_by TEXT REFERENCES users(id),
    updated_at TEXT NOT NULL
);

CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    section_id TEXT NOT NULL REFERENCES sections(id),
    stage TEXT NOT NULL CHECK (stage IN ('acquire', 'normalize', 'translate', 'speech_prep', 'validate', 'render')),
    render_key TEXT NOT NULL DEFAULT '', -- '' for non-render jobs: NULLs would defeat the UNIQUE below
    pool TEXT NOT NULL CHECK (pool IN ('acquire', 'translate', 'render')),
    state TEXT NOT NULL CHECK (state IN ('pending', 'leased', 'done', 'failed', 'cancelled')),
    priority_hint INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    lease_id TEXT,
    leased_by TEXT,
    lease_expires_at TEXT,
    input_hash TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (section_id, stage, render_key)
);
CREATE INDEX idx_jobs_lease ON jobs(pool, state, lease_expires_at);
CREATE INDEX idx_jobs_lease_id ON jobs(lease_id);
CREATE INDEX idx_jobs_state ON jobs(state, section_id, stage);                       -- status scans

-- ---------- Transitional: old-API state with no meaning in the new model ----------
-- Read and written only by the compatibility layer (readaloud/apps/server/routes/compat).
-- Dropped when the old worker and the PWA stop using the old API.

CREATE TABLE compat_work_state (       -- novels.total_chapters / processed_chapters drift and
    work_id TEXT PRIMARY KEY REFERENCES works(id),   -- queue_status 'active'/'scraping'
    total_chapters INTEGER NOT NULL DEFAULT 0,
    processed_chapters INTEGER NOT NULL DEFAULT 0,
    queue_activity TEXT CHECK (queue_activity IN ('active', 'scraping'))
);

CREATE TABLE compat_jobs (             -- the old whole-novel jobs listed by /api/jobs
    id TEXT PRIMARY KEY,
    novel_id TEXT NOT NULL,              -- no FK: the old API keeps jobs of deleted novels
    job_type TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    progress_percent REAL NOT NULL DEFAULT 0,
    current_step TEXT,
    error_message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX idx_compat_jobs_novel ON compat_jobs(novel_id);

CREATE TABLE compat_settings (         -- e.g. which user's entry holds the old shared tags
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
