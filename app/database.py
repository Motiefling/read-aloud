import aiosqlite

from app.config import get_database_path

DATABASE_PATH = get_database_path()

SQL_CREATE_TABLES = """
CREATE TABLE IF NOT EXISTS novels (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    source_url TEXT NOT NULL,
    total_chapters INTEGER DEFAULT 0,
    processed_chapters INTEGER DEFAULT 0,
    cover_image_path TEXT,
    status TEXT DEFAULT 'pending',
    queue_position INTEGER DEFAULT NULL,
    queue_status TEXT DEFAULT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS chapters (
    id TEXT PRIMARY KEY,
    novel_id TEXT NOT NULL REFERENCES novels(id),
    chapter_number INTEGER NOT NULL,
    title TEXT,
    title_english TEXT,
    source_url TEXT,
    audio_path TEXT,
    audio_duration_seconds REAL,
    audio_file_size_bytes INTEGER,
    status TEXT DEFAULT 'pending',
    pre_replacements_hash TEXT,
    post_replacements_hash TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(novel_id, chapter_number)
);

CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    novel_id TEXT NOT NULL REFERENCES novels(id),
    job_type TEXT NOT NULL,
    status TEXT DEFAULT 'queued',
    progress_percent REAL DEFAULT 0,
    current_step TEXT,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS playback_state (
    user_id TEXT NOT NULL DEFAULT '',
    novel_id TEXT NOT NULL REFERENCES novels(id),
    chapter_number INTEGER NOT NULL,
    position_seconds REAL NOT NULL DEFAULT 0,
    playback_speed REAL NOT NULL DEFAULT 2.0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, novel_id)
);

CREATE TABLE IF NOT EXISTS novel_tags (
    novel_id TEXT NOT NULL REFERENCES novels(id),
    tag TEXT NOT NULL,
    PRIMARY KEY (novel_id, tag)
);

CREATE TABLE IF NOT EXISTS notes (
    id TEXT PRIMARY KEY,
    novel_id TEXT NOT NULL REFERENCES novels(id),
    chapter_number INTEGER,
    user_id TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    body TEXT NOT NULL DEFAULT '',
    shared INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_notes_novel ON notes(novel_id);

CREATE TABLE IF NOT EXISTS user_settings (
    user_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, key)
);

CREATE TABLE IF NOT EXISTS listened_chapters (
    user_id TEXT NOT NULL,
    novel_id TEXT NOT NULL REFERENCES novels(id),
    chapter_number INTEGER NOT NULL,
    listened_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, novel_id, chapter_number)
);

CREATE TABLE IF NOT EXISTS pre_translation_replacements (
    id TEXT PRIMARY KEY,
    novel_id TEXT REFERENCES novels(id),
    find_text TEXT NOT NULL,
    replace_text TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_pre_repl_novel
    ON pre_translation_replacements(novel_id);

CREATE TABLE IF NOT EXISTS post_translation_replacements (
    id TEXT PRIMARY KEY,
    novel_id TEXT REFERENCES novels(id),
    find_text TEXT NOT NULL,
    replace_text TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_post_repl_novel
    ON post_translation_replacements(novel_id);
"""


async def get_db() -> aiosqlite.Connection:
    """Get an async database connection."""
    db = await aiosqlite.connect(DATABASE_PATH)
    db.row_factory = aiosqlite.Row
    return db


async def init_db() -> None:
    """Initialize the database — create tables if they don't exist."""
    DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
    db = await get_db()
    try:
        await db.executescript(SQL_CREATE_TABLES)
        # Migrations for existing databases
        cursor = await db.execute("PRAGMA table_info(chapters)")
        ch_columns = {row[1] for row in await cursor.fetchall()}
        if "title_english" not in ch_columns:
            await db.execute("ALTER TABLE chapters ADD COLUMN title_english TEXT")
        if "pre_replacements_hash" not in ch_columns:
            await db.execute(
                "ALTER TABLE chapters ADD COLUMN pre_replacements_hash TEXT"
            )
        if "post_replacements_hash" not in ch_columns:
            await db.execute(
                "ALTER TABLE chapters ADD COLUMN post_replacements_hash TEXT"
            )

        cursor = await db.execute("PRAGMA table_info(playback_state)")
        playback_columns = {row[1] for row in await cursor.fetchall()}
        if "user_id" not in playback_columns:
            await db.executescript(
                "ALTER TABLE playback_state RENAME TO playback_state_old;"
                "CREATE TABLE playback_state ("
                "user_id TEXT NOT NULL DEFAULT '', "
                "novel_id TEXT NOT NULL REFERENCES novels(id), "
                "chapter_number INTEGER NOT NULL, "
                "position_seconds REAL NOT NULL DEFAULT 0, "
                "playback_speed REAL NOT NULL DEFAULT 2.0, "
                "updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, "
                "PRIMARY KEY (user_id, novel_id));"
                "INSERT INTO playback_state "
                "(user_id, novel_id, chapter_number, position_seconds, playback_speed, updated_at) "
                "SELECT '', novel_id, chapter_number, position_seconds, playback_speed, updated_at "
                "FROM playback_state_old;"
                "DROP TABLE playback_state_old;"
            )

        cursor = await db.execute("PRAGMA table_info(novels)")
        novel_columns = {row[1] for row in await cursor.fetchall()}
        if "queue_position" not in novel_columns:
            await db.execute(
                "ALTER TABLE novels ADD COLUMN queue_position INTEGER DEFAULT NULL"
            )
        if "queue_status" not in novel_columns:
            await db.execute(
                "ALTER TABLE novels ADD COLUMN queue_status TEXT DEFAULT NULL"
            )

        # Migrate paths from BASE_DIR-relative (data\novels\... or data/novels/...)
        # to data_dir-relative (novels\...) for portable data directory support
        await db.execute(
            "UPDATE chapters SET audio_path = SUBSTR(audio_path, 6) "
            "WHERE audio_path LIKE 'data\\novels\\%'"
        )
        await db.execute(
            "UPDATE chapters SET audio_path = SUBSTR(audio_path, 6) "
            "WHERE audio_path LIKE 'data/novels/%'"
        )
        await db.execute(
            "UPDATE novels SET cover_image_path = SUBSTR(cover_image_path, 6) "
            "WHERE cover_image_path LIKE 'data\\novels\\%'"
        )
        await db.execute(
            "UPDATE novels SET cover_image_path = SUBSTR(cover_image_path, 6) "
            "WHERE cover_image_path LIKE 'data/novels/%'"
        )

        await db.commit()
    finally:
        await db.close()
