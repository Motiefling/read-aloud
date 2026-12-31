-- 0010_work_genres: the genres a work's site gives it, as the site writes them (DESIGN_LOG D44).
-- Only adds an empty table. The server fills it from the sites' book pages, one book at a time.

CREATE TABLE work_genres (
    work_id TEXT NOT NULL REFERENCES works(id),
    genre TEXT NOT NULL,
    PRIMARY KEY (work_id, genre)
);
