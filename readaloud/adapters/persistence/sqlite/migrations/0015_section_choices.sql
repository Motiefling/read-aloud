-- 0015_section_choices: the chapters somebody took out of their own copy of a book, because they are no chapters (DESIGN_LOG D56).
-- The chapter itself stays as it is, for everybody else and for putting it back. None are made here, so nothing changes.

CREATE TABLE section_choices (
    entry_id TEXT NOT NULL REFERENCES library_entries(id),
    section_id TEXT NOT NULL REFERENCES sections(id),
    removed INTEGER NOT NULL,            -- 0: looked at and kept, or put back, so it isn't suggested again
    updated_at TEXT NOT NULL,
    PRIMARY KEY (entry_id, section_id)
);
