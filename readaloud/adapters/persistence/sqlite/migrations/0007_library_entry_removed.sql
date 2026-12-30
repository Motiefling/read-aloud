-- 0007_library_entry_removed: a user can take a work out of their library (/api/v2) without losing
-- anything: the entry is hidden (removed_at), its progress, listened marks and tags stay, and adding
-- the work again brings them back. Nothing is hard-deleted (CLAUDE.md invariant).

ALTER TABLE library_entries ADD COLUMN removed_at TEXT;
