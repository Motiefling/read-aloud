"""Synthetic fixture data for the characterization tests.

The schema comes from the app's own ``init_db()``; this module only seeds rows
and small dummy files. Ids are readable strings so snapshots are easy to read;
seeded timestamps are all in 2025 so the normalizer can tell them apart from
timestamps the app writes during a test (those become ``<now>``).

Three novels:
- ``novel-long``: 45 chapters across every status (audio_ready, translated,
  scraped, error), queued, with a cover, tags, notes and rules.
- ``novel-short``: 5 audio_ready chapters, completed, not in the queue.
- ``novel-paused``: Chinese title, 3 scraped chapters, paused in the queue.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from app.utils.replacements import hash_rules

USER_A = "user-a@example.com"
USER_B = "user-b@example.com"
LOCAL = "local"  # what the app calls a caller with no Tailscale header

LONG, SHORT, PAUSED = "novel-long", "novel-short", "novel-paused"

PRE_RULES = [  # (id, novel_id, find, replace)
    ("pre-global-1", None, "道友", "fellow Daoist"),
    ("pre-long-1", LONG, "叶默", "Ye Mo"),
]
POST_RULES = [
    ("post-global-1", None, "Qi", "Chee"),
    ("post-global-2", None, "Dao", "Dow"),
    ("post-long-1", LONG, "Ye Mo", "Yeh Mo"),
    ("post-short-1", SHORT, "Lin", "Linn"),
]


def _ts(day: int, hour: int = 10) -> str:
    return f"2025-01-{day:02d} {hour:02d}:00:00"


def long_chapter_status(n: int) -> str:
    if n <= 20:
        return "audio_ready"
    if n <= 28:
        return "translated"
    if n <= 41:
        return "scraped"
    return "error"


def current_hashes(novel_id: str) -> tuple[str, str]:
    pre = [(f, r) for _, nid, f, r in PRE_RULES if nid in (None, novel_id)]
    post = [(f, r) for _, nid, f, r in POST_RULES if nid in (None, novel_id)]
    return hash_rules(pre), hash_rules(post)


def _write(path: Path, data: bytes | str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(data, str):
        path.write_text(data, encoding="utf-8")
    else:
        path.write_bytes(data)


def seed(db_path: Path, data_dir: Path) -> None:
    """Seed rows that exist before the server starts."""
    con = sqlite3.connect(db_path)
    try:
        _seed_novels(con)
        _seed_chapters(con, data_dir)
        _seed_jobs(con)
        _seed_user_state(con)
        _seed_notes(con)
        _seed_rules(con)
        con.commit()
    finally:
        con.close()


def seed_after_startup(db_path: Path) -> None:
    """Rows that startup would otherwise rewrite: a running job, an active novel."""
    con = sqlite3.connect(db_path)
    try:
        con.execute(
            "INSERT INTO jobs (id, novel_id, job_type, status, progress_percent, "
            "current_step, created_at, updated_at) VALUES "
            "('job-long-processing-running', ?, 'processing', 'running', 44.4, "
            "'Processing', ?, ?)",
            (LONG, _ts(9), _ts(9)),
        )
        con.execute(
            "UPDATE novels SET queue_status = 'active', status = 'processing' WHERE id = ?",
            (LONG,),
        )
        con.commit()
    finally:
        con.close()


def _seed_novels(con: sqlite3.Connection) -> None:
    rows = [
        (LONG, "Long Novel", "https://www.ttkan.co/novel/chapters/long-novel", 45, 20,
         "novels/novel-long/cover.jpg", "processing", 1, "active", _ts(1), _ts(8)),
        (SHORT, "Short Novel", "https://funs.me/book/1234.html", 5, 5,
         None, "completed", None, None, _ts(2), _ts(3)),
        (PAUSED, "第三本小说", "https://www.dxmwx.org/book/999.html", 3, 0,
         None, "pending", 2, "paused", _ts(3), _ts(3)),
    ]
    con.executemany(
        "INSERT INTO novels (id, title, source_url, total_chapters, processed_chapters, "
        "cover_image_path, status, queue_position, queue_status, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    con.execute(
        "INSERT INTO novel_tags (novel_id, tag) VALUES (?, 'cultivation'), (?, 'chinese'), "
        "(?, 'chinese')",
        (LONG, LONG, SHORT),
    )


def _chapter(con, data_dir: Path, novel_id: str, n: int, status: str,
             pre_hash: str | None, post_hash: str | None, audio_on_disk: bool = True) -> None:
    folder = data_dir / "novels" / novel_id
    stem = f"chapter_{n:04d}"
    audio_path = f"novels/{novel_id}/{stem}.mp3" if status == "audio_ready" else None
    _write(folder / f"{stem}.zh.txt", f"第{n}章 内容。\n第二段。\n")
    if status in ("audio_ready", "translated"):
        _write(folder / f"{stem}.en.txt", f"Chapter {n} text.\nSecond paragraph.\n")
    if audio_path and audio_on_disk:
        _write(data_dir / audio_path, f"ID3-dummy-{novel_id}-{n:04d}".encode())
    con.execute(
        "INSERT INTO chapters (id, novel_id, chapter_number, title, title_english, "
        "source_url, audio_path, audio_duration_seconds, audio_file_size_bytes, status, "
        "pre_replacements_hash, post_replacements_hash, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            f"ch-{novel_id}-{n:04d}", novel_id, n, f"第{n}章",
            f"Chapter {n}" if status in ("audio_ready", "translated") else None,
            f"https://example.test/{novel_id}/{n}.html", audio_path,
            600.0 + n if audio_path else None, 100_000 + n if audio_path else None,
            status, pre_hash, post_hash, _ts(4),
        ),
    )


def _seed_chapters(con, data_dir: Path) -> None:
    _write(data_dir / "novels" / LONG / "cover.jpg", b"\xff\xd8\xff-dummy-cover")
    pre_now, post_now = current_hashes(LONG)
    for n in range(1, 46):
        status = long_chapter_status(n)
        # Hashes: 1-15 current, 16-18 stale, 19-20 never stamped, 21-28 current pre only.
        if n <= 15:
            pre_h, post_h = pre_now, post_now
        elif n <= 18:
            pre_h, post_h = "stale-pre-hash", "stale-post-hash"
        elif n <= 20:
            pre_h, post_h = None, None
        elif n <= 28:
            pre_h, post_h = pre_now, None
        else:
            pre_h, post_h = None, None
        # Chapter 20's MP3 is missing on disk (row says audio_ready).
        _chapter(con, data_dir, LONG, n, status, pre_h, post_h, audio_on_disk=(n != 20))
    pre_s, post_s = current_hashes(SHORT)
    for n in range(1, 6):
        _chapter(con, data_dir, SHORT, n, "audio_ready", pre_s, post_s)
    for n in range(1, 4):
        _chapter(con, data_dir, PAUSED, n, "scraped", None, None)


def _seed_jobs(con) -> None:
    rows = [
        ("job-long-scrape-done", LONG, "scrape", "completed", 100, "Done", None, _ts(1)),
        ("job-long-processing-old", LONG, "processing", "completed", 100, "Done", None, _ts(2)),
        ("job-long-processing-failed", LONG, "processing", "failed", 30, "Translating",
         "CUDA out of memory", _ts(3)),
        ("job-long-full-running", LONG, "full_pipeline", "running", 50, "Processing", None, _ts(4)),
        ("job-short-scrape-failed", SHORT, "scrape", "failed", 0, None, "HTTP 503", _ts(2, 11)),
        ("job-short-check-done", SHORT, "check_updates", "completed", 100, "No new chapters",
         None, _ts(5)),
        ("job-short-check-failed", SHORT, "check_updates", "failed", 0, None, "timeout", _ts(5, 11)),
        ("job-paused-scrape-queued", PAUSED, "scrape", "queued", 0, "Queued", None, _ts(6)),
        ("job-paused-processing-interrupted", PAUSED, "processing", "interrupted", 0,
         "Server restarted", None, _ts(7)),
    ]
    con.executemany(
        "INSERT INTO jobs (id, novel_id, job_type, status, progress_percent, current_step, "
        "error_message, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [r + (r[-1],) for r in rows],
    )


def _seed_user_state(con) -> None:
    con.executemany(
        "INSERT INTO user_settings (user_id, key, value, updated_at) VALUES (?, ?, ?, ?)",
        [
            (USER_A, "novel_sort", '"recent"', _ts(5)),
            (USER_A, "hide_read", "true", _ts(5)),
            (USER_A, "playback_speed", "2.5", _ts(5)),
            (USER_B, "chapter_sort", '"desc"', _ts(5)),
        ],
    )
    con.executemany(
        "INSERT INTO playback_state (user_id, novel_id, chapter_number, position_seconds, "
        "playback_speed, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
        [
            (USER_A, LONG, 6, 123.5, 2.5, _ts(8)),
            (USER_A, SHORT, 5, 10.0, 2.0, _ts(6)),
            (USER_B, SHORT, 2, 0.0, 1.5, _ts(7)),
            ("", LONG, 3, 42.0, 2.0, _ts(1)),  # legacy row from before per-user state
        ],
    )
    listened = [(USER_A, LONG, n, _ts(6)) for n in range(1, 6)]
    listened += [(USER_A, SHORT, n, _ts(6)) for n in range(1, 5)]
    listened += [(USER_B, SHORT, 1, _ts(7)), (LOCAL, SHORT, 2, _ts(7))]
    con.executemany(
        "INSERT INTO listened_chapters (user_id, novel_id, chapter_number, listened_at) "
        "VALUES (?, ?, ?, ?)",
        listened,
    )


def _seed_notes(con) -> None:
    rows = [
        ("note-a-book-private", LONG, None, USER_A, "Names", "Ye Mo is the lead.", 0, _ts(6)),
        ("note-a-ch3-shared", LONG, 3, USER_A, "Ch 3", "The auction starts here.", 1, _ts(6, 11)),
        ("note-b-ch3-private", LONG, 3, USER_B, "", "B's private thought", 0, _ts(7)),
        ("note-b-book-shared", SHORT, None, USER_B, "Shared by B", "Worth reading", 1, _ts(7, 11)),
        ("note-local-private", SHORT, 2, LOCAL, "Local", "100% sure_thing", 0, _ts(8)),
    ]
    con.executemany(
        "INSERT INTO notes (id, novel_id, chapter_number, user_id, title, body, shared, "
        "created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [r + (r[-1],) for r in rows],
    )


def _seed_rules(con) -> None:
    for table, rules in (("pre_translation_replacements", PRE_RULES),
                         ("post_translation_replacements", POST_RULES)):
        con.executemany(
            f"INSERT INTO {table} (id, novel_id, find_text, replace_text, created_at, "
            "updated_at) VALUES (?, ?, ?, ?, ?, ?)",
            [r + (_ts(5), _ts(5)) for r in rules],
        )
