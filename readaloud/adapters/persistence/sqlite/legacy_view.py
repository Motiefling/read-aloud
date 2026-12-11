"""The new tables seen in the old app's shape.

- ``section_facts`` / ``work_facts``: the inputs ``core.legacy.status`` derives the old
  ``status`` strings from (one query each, fast enough for 135k sections).
- ``export_rows``: every old table rebuilt from the new ones. The import migration's
  invariant checks compare it with the old data; the compatibility tests diff it against the
  phase 0 snapshots; ``write_legacy_db`` turns it into an old-schema file (a rollback path).

Removed (soft-deleted) works and sections are left out, but listened marks and notes that
point at a removed section are still exported, and rules of a removed work too: that is what
the old app did when a chapter or novel was deleted (phase 0 bugs 3 and 4).
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from ....base.ids import unwrap_legacy_hash
from ....core.legacy.status import SectionFacts, WorkFacts, chapter_status, novel_status, queue_status
from .connection import split_statements

LEGACY_KEY_PREFIX = "legacy/"

# The old app's schema (app/database.py, with every column init_db adds), kept here as the
# definition of the format write_legacy_db produces.
OLD_SCHEMA = """
CREATE TABLE novels (id TEXT PRIMARY KEY, title TEXT NOT NULL, source_url TEXT NOT NULL,
    total_chapters INTEGER DEFAULT 0, processed_chapters INTEGER DEFAULT 0, cover_image_path TEXT,
    status TEXT DEFAULT 'pending', queue_position INTEGER DEFAULT NULL, queue_status TEXT DEFAULT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE chapters (id TEXT PRIMARY KEY, novel_id TEXT NOT NULL REFERENCES novels(id),
    chapter_number INTEGER NOT NULL, title TEXT, title_english TEXT, source_url TEXT, audio_path TEXT,
    audio_duration_seconds REAL, audio_file_size_bytes INTEGER, status TEXT DEFAULT 'pending',
    pre_replacements_hash TEXT, post_replacements_hash TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, UNIQUE(novel_id, chapter_number));
CREATE TABLE jobs (id TEXT PRIMARY KEY, novel_id TEXT NOT NULL REFERENCES novels(id), job_type TEXT NOT NULL,
    status TEXT DEFAULT 'queued', progress_percent REAL DEFAULT 0, current_step TEXT, error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE playback_state (user_id TEXT NOT NULL DEFAULT '', novel_id TEXT NOT NULL REFERENCES novels(id),
    chapter_number INTEGER NOT NULL, position_seconds REAL NOT NULL DEFAULT 0,
    playback_speed REAL NOT NULL DEFAULT 2.0, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, novel_id));
CREATE TABLE novel_tags (novel_id TEXT NOT NULL REFERENCES novels(id), tag TEXT NOT NULL,
    PRIMARY KEY (novel_id, tag));
CREATE TABLE notes (id TEXT PRIMARY KEY, novel_id TEXT NOT NULL REFERENCES novels(id), chapter_number INTEGER,
    user_id TEXT NOT NULL, title TEXT NOT NULL DEFAULT '', body TEXT NOT NULL DEFAULT '',
    shared INTEGER NOT NULL DEFAULT 0, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE user_settings (user_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (user_id, key));
CREATE TABLE listened_chapters (user_id TEXT NOT NULL, novel_id TEXT NOT NULL REFERENCES novels(id),
    chapter_number INTEGER NOT NULL, listened_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, novel_id, chapter_number));
CREATE TABLE pre_translation_replacements (id TEXT PRIMARY KEY, novel_id TEXT REFERENCES novels(id),
    find_text TEXT NOT NULL, replace_text TEXT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE post_translation_replacements (id TEXT PRIMARY KEY, novel_id TEXT REFERENCES novels(id),
    find_text TEXT NOT NULL, replace_text TEXT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
"""

OLD_COLUMNS = {
    "novels": ["id", "title", "source_url", "total_chapters", "processed_chapters", "cover_image_path",
               "status", "queue_position", "queue_status", "created_at", "updated_at"],
    "chapters": ["id", "novel_id", "chapter_number", "title", "title_english", "source_url", "audio_path",
                 "audio_duration_seconds", "audio_file_size_bytes", "status", "pre_replacements_hash",
                 "post_replacements_hash", "created_at"],
    "jobs": ["id", "novel_id", "job_type", "status", "progress_percent", "current_step", "error_message",
             "created_at", "updated_at"],
    "playback_state": ["user_id", "novel_id", "chapter_number", "position_seconds", "playback_speed", "updated_at"],
    "novel_tags": ["novel_id", "tag"],
    "notes": ["id", "novel_id", "chapter_number", "user_id", "title", "body", "shared", "created_at", "updated_at"],
    "user_settings": ["user_id", "key", "value", "updated_at"],
    "listened_chapters": ["user_id", "novel_id", "chapter_number", "listened_at"],
    "pre_translation_replacements": ["id", "novel_id", "find_text", "replace_text", "created_at", "updated_at"],
    "post_translation_replacements": ["id", "novel_id", "find_text", "replace_text", "created_at", "updated_at"],
}


def legacy_path_of(key: str | None) -> str | None:
    """Storage key -> the data-dir-relative path the old app stored."""
    if key is None:
        return None
    return key[len(LEGACY_KEY_PREFIX):] if key.startswith(LEGACY_KEY_PREFIX) else key


_FACTS_SQL = """
SELECT s.id,
  (SELECT j.stage FROM jobs j WHERE j.section_id = s.id AND j.state IN ('pending', 'leased')
     ORDER BY j.stage = 'translate' DESC, j.stage LIMIT 1),
  EXISTS (SELECT 1 FROM jobs j WHERE j.section_id = s.id AND j.state = 'failed'),
  EXISTS (SELECT 1 FROM renders r WHERE r.section_id = s.id),
  (SELECT r.state FROM stage_records r WHERE r.section_id = s.id AND r.stage = 'translate'),
  EXISTS (SELECT 1 FROM stage_records r WHERE r.section_id = s.id AND r.stage = 'acquire' AND r.state = 'done')
FROM sections s
"""


def section_facts(con: sqlite3.Connection, *, work_id: str | None = None, section_id: str | None = None,
                  work_ids: list[str] | None = None, live_only: bool = False) -> dict[str, SectionFacts]:
    """One section or one work: per-section index lookups (~0.1 s for 6,500 sections). Many
    works or everything: one scan per table merged in Python (per-row lookups cost ~5 µs
    each; 90k sections took 1.6 s that way, 0.5 s scanning)."""
    if section_id is None and work_id is None:
        return {sid: f for sid, (_, f) in _scan_facts(con, work_ids, live_only).items()}
    clauses, args = (["s.id = ?"], [section_id]) if section_id is not None else (["s.work_id = ?"], [work_id])
    if live_only:
        clauses.append("s.removed_at IS NULL")
    rows = con.execute(_FACTS_SQL + " WHERE " + " AND ".join(clauses), tuple(args))
    return {r[0]: SectionFacts(r[1], bool(r[2]), bool(r[3]), r[4], bool(r[5])) for r in rows}


def _scan_facts(con: sqlite3.Connection, work_ids: list[str] | None, live_only: bool) -> dict[str, tuple[str, SectionFacts]]:
    clauses, args = [], []
    if work_ids is not None:
        clauses.append(f"work_id IN ({', '.join('?' * len(work_ids))})")
        args += list(work_ids)
    if live_only:
        clauses.append("removed_at IS NULL")
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    active: dict[str, str] = {}
    for sid, stage in con.execute("SELECT section_id, stage FROM jobs WHERE state IN ('pending', 'leased')"):
        cur = active.get(sid)
        if cur != "translate":
            active[sid] = "translate" if stage == "translate" else min(stage, cur or stage)
    failed = {r[0] for r in con.execute("SELECT section_id FROM jobs WHERE state = 'failed'")}
    rendered = {r[0] for r in con.execute("SELECT DISTINCT section_id FROM renders")}
    translate = dict(con.execute("SELECT section_id, state FROM stage_records WHERE stage = 'translate'").fetchall())
    acquired = {r[0] for r in con.execute("SELECT section_id FROM stage_records WHERE stage = 'acquire' AND state = 'done'")}
    return {sid: (wid, SectionFacts(active.get(sid), sid in failed, sid in rendered, translate.get(sid), sid in acquired))
            for sid, wid in con.execute(f"SELECT id, work_id FROM sections {where}", args)}


def section_facts_by_work(con: sqlite3.Connection, work_ids: list[str]) -> dict[str, list[SectionFacts]]:
    """Facts of the live sections of several works, grouped by work."""
    out: dict[str, list[SectionFacts]] = {w: [] for w in work_ids}
    if work_ids:
        for wid, f in _scan_facts(con, work_ids, live_only=True).values():
            out[wid].append(f)
    return out


def work_facts(con: sqlite3.Connection, work_id: str | None = None) -> dict[str, WorkFacts]:
    sql = """
    SELECT w.id AS id, q.work_id IS NOT NULL AS queued, COALESCE(q.paused, 0) AS paused,
           c.queue_activity AS activity, w.acquire_state = 'failed' AS acquire_failed,
           EXISTS (SELECT 1 FROM sections s JOIN renders r ON r.section_id = s.id
                   WHERE s.work_id = w.id AND s.removed_at IS NULL) AS has_audio
    FROM works w
    LEFT JOIN queue_order q ON q.work_id = w.id
    LEFT JOIN compat_work_state c ON c.work_id = w.id
    WHERE w.removed_at IS NULL"""
    args: tuple = ()
    if work_id is not None:
        sql, args = sql + " AND w.id = ?", (work_id,)
    return {r["id"]: WorkFacts(bool(r["queued"]), bool(r["paused"]), r["activity"],
                               bool(r["acquire_failed"]), bool(r["has_audio"]))
            for r in con.execute(sql, args)}


def _latest_renders(con: sqlite3.Connection) -> dict[str, sqlite3.Row]:
    out: dict[str, sqlite3.Row] = {}
    for r in con.execute("SELECT * FROM renders ORDER BY section_id, created_at, preset_hash"):
        out[r["section_id"]] = r   # last one per section wins
    return out


def export_rows(con: sqlite3.Connection) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {t: [] for t in OLD_COLUMNS}
    wfacts = work_facts(con)
    for w in con.execute("""SELECT w.*, q.position, c.total_chapters, c.processed_chapters,
                                   (SELECT added_url FROM work_sources s WHERE s.work_id = w.id
                                    ORDER BY source, identity LIMIT 1) AS url
                            FROM works w LEFT JOIN queue_order q ON q.work_id = w.id
                            LEFT JOIN compat_work_state c ON c.work_id = w.id
                            WHERE w.removed_at IS NULL"""):
        f = wfacts[w["id"]]
        out["novels"].append({
            "id": w["id"], "title": w["title"], "source_url": w["url"] or "",
            "total_chapters": w["total_chapters"] or 0, "processed_chapters": w["processed_chapters"] or 0,
            "cover_image_path": legacy_path_of(w["cover_key"]), "status": novel_status(f),
            "queue_position": w["position"], "queue_status": queue_status(f),
            "created_at": w["created_at"], "updated_at": w["updated_at"],
        })

    sfacts = section_facts(con)
    renders = _latest_renders(con)
    records: dict[tuple[str, str], sqlite3.Row] = {
        (r["section_id"], r["stage"]): r
        for r in con.execute("SELECT section_id, stage, input_hash FROM stage_records "
                             "WHERE stage IN ('translate', 'speech_prep')")}
    numbers: dict[str, tuple[str, int | None]] = {}
    for s in con.execute("SELECT s.* , w.removed_at AS work_removed FROM sections s "
                         "JOIN works w ON w.id = s.work_id"):
        numbers[s["id"]] = (s["work_id"], s["number"])
        if s["removed_at"] or s["work_removed"]:
            continue
        r = renders.get(s["id"])
        pre, post = records.get((s["id"], "translate")), records.get((s["id"], "speech_prep"))
        out["chapters"].append({
            "id": s["id"], "novel_id": s["work_id"], "chapter_number": s["number"], "title": s["title"],
            "title_english": s["title_translated"], "source_url": s["source_ref"],
            "audio_path": legacy_path_of(r["audio_key"]) if r else None,
            "audio_duration_seconds": r["duration_s"] if r else None,
            "audio_file_size_bytes": r["bytes"] if r else None,
            "status": chapter_status(sfacts[s["id"]]),
            "pre_replacements_hash": unwrap_legacy_hash(pre["input_hash"]) if pre else None,
            "post_replacements_hash": unwrap_legacy_hash(post["input_hash"]) if post else None,
            "created_at": s["created_at"],
        })

    for j in con.execute("SELECT * FROM compat_jobs"):
        out["jobs"].append({c: j[c] for c in OLD_COLUMNS["jobs"]})

    live_works = {n["id"] for n in out["novels"]}
    for p in con.execute("""SELECT e.user_id, e.work_id, s.number, p.position_s, p.speed, p.updated_at
                            FROM progress p JOIN library_entries e ON e.id = p.entry_id
                            JOIN sections s ON s.id = p.section_id"""):
        if p["work_id"] in live_works:
            out["playback_state"].append({
                "user_id": p["user_id"], "novel_id": p["work_id"], "chapter_number": p["number"],
                "position_seconds": p["position_s"], "playback_speed": p["speed"], "updated_at": p["updated_at"]})
    for t in con.execute("""SELECT DISTINCT e.work_id, t.tag FROM entry_tags t
                            JOIN library_entries e ON e.id = t.entry_id"""):
        if t["work_id"] in live_works:
            out["novel_tags"].append({"novel_id": t["work_id"], "tag": t["tag"]})
    for l in con.execute("""SELECT e.user_id, e.work_id, s.number, l.listened_at FROM listened_sections l
                            JOIN library_entries e ON e.id = l.entry_id
                            JOIN sections s ON s.id = l.section_id"""):
        if l["work_id"] in live_works:
            out["listened_chapters"].append({"user_id": l["user_id"], "novel_id": l["work_id"],
                                             "chapter_number": l["number"], "listened_at": l["listened_at"]})
    for n in con.execute("SELECT * FROM notes"):
        if n["work_id"] in live_works:
            out["notes"].append({
                "id": n["id"], "novel_id": n["work_id"],
                "chapter_number": numbers[n["section_id"]][1] if n["section_id"] else None,
                "user_id": n["author_id"], "title": n["title"], "body": n["body"], "shared": n["shared"],
                "created_at": n["created_at"], "updated_at": n["updated_at"]})
    for s in con.execute("SELECT * FROM user_settings"):
        out["user_settings"].append({c: s[c] for c in OLD_COLUMNS["user_settings"]})
    for r in con.execute("SELECT * FROM replacement_rules"):
        table = "pre_translation_replacements" if r["stage"] == "translate" else "post_translation_replacements"
        out[table].append({"id": r["id"], "novel_id": r["work_id"], "find_text": r["find_text"],
                           "replace_text": r["replace_text"], "created_at": r["created_at"],
                           "updated_at": r["updated_at"]})
    return out


def write_legacy_db(con: sqlite3.Connection, path: Path | str) -> None:
    """Write ``export_rows`` into a fresh file with the old app's schema."""
    rows = export_rows(con)
    out = sqlite3.connect(str(path))
    try:
        for stmt in split_statements(OLD_SCHEMA):
            out.execute(stmt)
        for table, cols in OLD_COLUMNS.items():
            out.executemany(
                f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                [tuple(r[c] for c in cols) for r in rows[table]])
        out.commit()
    finally:
        out.close()
