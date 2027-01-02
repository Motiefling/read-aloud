-- 0016_voices: voices people made themselves, offered to everybody beside the engine's own (DESIGN_LOG D57).
-- The recipe is the voice preset; an earlier version of a voice stays in voice_presets under its own hash, for the
-- books that are narrated in it. None are made here, so nothing changes.

CREATE TABLE voices (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    preset_hash TEXT NOT NULL REFERENCES voice_presets(hash),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    removed_at TEXT
);
