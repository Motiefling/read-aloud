"""LibraryRepository on SQLite."""

from __future__ import annotations

import sqlite3
from dataclasses import replace

from ....base.ids import stable_id
from ....base.models import LibraryEntry, Note, Progress
from ....core.ports.library import ListenedMark, ProgressView
from . import choices, rows


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class SqliteLibraryRepository:
    def __init__(self, con: sqlite3.Connection) -> None:
        self.con = con

    def ensure_user(self, user_id: str, now: str) -> None:
        self.con.execute("INSERT OR IGNORE INTO users (id, display_name, created_at) VALUES (?, NULL, ?)",
                         (user_id, now))

    # ---------------- entries and tags ----------------
    def entry(self, user_id: str, work_id: str) -> LibraryEntry | None:
        r = self.con.execute("SELECT * FROM library_entries WHERE user_id = ? AND work_id = ?",
                             (user_id, work_id)).fetchone()
        if r is None:
            return None
        tags = tuple(t[0] for t in self.con.execute("SELECT tag FROM entry_tags WHERE entry_id = ? ORDER BY tag",
                                                    (r["id"],)))
        return rows.entry(r, tags)

    def ensure_entry(self, user_id: str, work_id: str, now: str) -> LibraryEntry:
        existing = self.entry(user_id, work_id)
        if existing:
            return existing
        self.ensure_user(user_id, now)
        entry = LibraryEntry(id=stable_id("entry", user_id, work_id), user_id=user_id, work_id=work_id, added_at=now)
        self.con.execute("INSERT INTO library_entries (id, user_id, work_id, preset_hash, added_at) "
                         f"VALUES (?, ?, ?, {self._SHARED_NARRATION}, ?)", (entry.id, user_id, work_id, work_id, work_id, now))
        return self.entry(user_id, work_id)

    # ---------------- which narration of a work somebody hears ----------------
    # Somebody new gets the one with the most chapters, among equals that of whoever added the work. NULL while
    # nobody has chosen: then the work has one narration, or none yet.
    _SHARED_NARRATION = """(WITH chosen AS (
        SELECT e.preset_hash, e.user_id IS w.added_by AS adder, e.added_at FROM library_entries e JOIN works w ON w.id = e.work_id
        WHERE e.work_id = ? AND e.preset_hash IS NOT NULL ORDER BY adder DESC, e.added_at, e.id LIMIT 1)
        SELECT COALESCE((SELECT r.preset_hash FROM sections s CROSS JOIN renders r ON r.section_id = s.id
            WHERE s.work_id = ? AND s.removed_at IS NULL GROUP BY 1
            ORDER BY COUNT(*) DESC, r.preset_hash = (SELECT preset_hash FROM chosen) DESC, MIN(r.created_at) LIMIT 1), c.preset_hash) FROM chosen c)"""

    def narration(self, user_id: str, work_id: str) -> str | None:
        """The voice preset of what this user hears; without the work on their shelf, what they would get."""
        entry = self.entry(user_id, work_id)
        return entry.preset_hash if entry else self.con.execute(f"SELECT {self._SHARED_NARRATION}", (work_id, work_id)).fetchone()[0]

    def choose_narration(self, user_id: str, work_id: str, preset_hash: str) -> None:
        self.con.execute("UPDATE library_entries SET preset_hash = ? WHERE user_id = ? AND work_id = ?", (preset_hash, user_id, work_id))

    def change_narration(self, work_id: str, old: str | None, new: str) -> None:
        """For everybody who hears ``old`` (None: those who never chose)."""
        self.con.execute("UPDATE library_entries SET preset_hash = ? WHERE work_id = ? AND preset_hash IS ?", (new, work_id, old))

    def narrations_heard(self, work_id: str) -> set[str | None]:
        """By those who have the work on their shelf."""
        return {r[0] for r in self.con.execute(
            "SELECT DISTINCT preset_hash FROM library_entries WHERE work_id = ? AND removed_at IS NULL", (work_id,))}

    def entries(self, user_id: str) -> list[LibraryEntry]:
        """The user's library (entries not removed), oldest first."""
        tags = self.tags_by_work(user_id)
        return [rows.entry(r, tuple(tags.get(r["work_id"], ()))) for r in self.con.execute(
            "SELECT e.* FROM library_entries e JOIN works w ON w.id = e.work_id WHERE e.user_id = ? "
            "AND e.removed_at IS NULL AND w.removed_at IS NULL ORDER BY e.added_at, e.work_id", (user_id,))]

    def add_entry(self, user_id: str, work_id: str, now: str) -> LibraryEntry:
        """Put a work in the library; a removed entry comes back with its progress and marks.
        Also what playing or marking a chapter listened does: activity on a work re-adds it."""
        entry = self.ensure_entry(user_id, work_id, now)
        if entry.removed_at is not None:
            self.con.execute("UPDATE library_entries SET removed_at = NULL WHERE id = ?", (entry.id,))
            entry = replace(entry, removed_at=None)
        return entry

    def remove_entry(self, user_id: str, work_id: str, now: str) -> bool:
        """Hide the entry (soft delete). False if there was none to remove."""
        return self.con.execute("UPDATE library_entries SET removed_at = ? WHERE user_id = ? AND work_id = ? "
                                "AND removed_at IS NULL", (now, user_id, work_id)).rowcount > 0

    def tags_by_work(self, user_id: str) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        for r in self.con.execute("SELECT e.work_id, t.tag FROM entry_tags t JOIN library_entries e ON e.id = t.entry_id "
                                  "WHERE e.user_id = ? ORDER BY t.tag", (user_id,)):
            out.setdefault(r["work_id"], []).append(r["tag"])
        return out

    def set_tags(self, entry_id: str, tags: list[str]) -> None:
        self.con.execute("DELETE FROM entry_tags WHERE entry_id = ?", (entry_id,))
        self.con.executemany("INSERT INTO entry_tags (entry_id, tag) VALUES (?, ?)", [(entry_id, t) for t in tags])

    # ---------------- chapters taken out of their own copy (D56) ----------------
    def section_choices(self, user_id: str, work_id: str) -> dict[str, bool]:
        return choices.find(self.con, user_id, work_id)

    def choose_sections(self, entry_id: str, section_ids: list[str], removed: bool, now: str) -> None:
        choices.save(self.con, entry_id, section_ids, removed, now)

    # ---------------- listened ----------------
    def mark_listened(self, user_id: str, work_id: str, section_id: str, now: str) -> None:
        entry = self.add_entry(user_id, work_id, now)      # listening puts a removed work back (Port, 1b)
        self.con.execute("INSERT OR IGNORE INTO listened_sections (entry_id, section_id, listened_at) VALUES (?, ?, ?)",
                         (entry.id, section_id, now))

    def unmark_listened(self, user_id: str, work_id: str, section_id: str) -> None:
        self.con.execute("DELETE FROM listened_sections WHERE section_id = ? AND entry_id IN "
                         "(SELECT id FROM library_entries WHERE user_id = ? AND work_id = ?)",
                         (section_id, user_id, work_id))

    def listened(self, user_id: str) -> list[ListenedMark]:
        """Ordered by chapter number, then work (the old API's order)."""
        return [ListenedMark(r["work_id"], r["section_id"], r["number"], r["listened_at"]) for r in self.con.execute(
            "SELECT e.work_id, l.section_id, s.number, l.listened_at FROM listened_sections l "
            "JOIN library_entries e ON e.id = l.entry_id JOIN sections s ON s.id = l.section_id "
            "WHERE e.user_id = ? ORDER BY s.number, e.work_id", (user_id,))]

    # ---------------- progress ----------------
    _PROGRESS = ("SELECT p.*, e.work_id, s.number FROM progress p JOIN library_entries e ON e.id = p.entry_id "
                 "JOIN sections s ON s.id = p.section_id WHERE e.user_id = ?")

    def progress(self, user_id: str, work_id: str) -> ProgressView | None:
        r = self.con.execute(self._PROGRESS + " AND e.work_id = ?", (user_id, work_id)).fetchone()
        return ProgressView(r["work_id"], r["number"], rows.progress(r)) if r else None

    def all_progress(self, user_id: str) -> list[ProgressView]:
        """Most recently updated first (ties by work id, as the old API returned them)."""
        return [ProgressView(r["work_id"], r["number"], rows.progress(r))
                for r in self.con.execute(self._PROGRESS + " ORDER BY p.updated_at DESC, e.work_id", (user_id,))]

    def save_progress(self, user_id: str, work_id: str, progress: Progress, now: str, *,
                      only_if_absent: bool = False) -> None:
        entry = self.add_entry(user_id, work_id, now)      # playing puts a removed work back (Port, 1b)
        p = replace(progress, entry_id=entry.id)
        verb = "INSERT OR IGNORE" if only_if_absent else "INSERT"
        tail = "" if only_if_absent else (
            " ON CONFLICT(entry_id) DO UPDATE SET section_id = excluded.section_id, position_s = excluded.position_s, "
            "block_id = excluded.block_id, speed = excluded.speed, updated_at = excluded.updated_at")
        self.con.execute(f"{verb} INTO progress (entry_id, section_id, position_s, block_id, speed, updated_at) "
                         f"VALUES (?, ?, ?, ?, ?, ?){tail}",
                         (p.entry_id, p.section_id, p.position_s, p.block_id, p.speed, p.updated_at))

    # ---------------- settings ----------------
    def settings(self, user_id: str) -> dict[str, str]:
        return {r["key"]: r["value"] for r in self.con.execute(
            "SELECT key, value FROM user_settings WHERE user_id = ? ORDER BY key", (user_id,))}

    def anybody_with(self, key: str, value_json: str) -> bool:
        return self.con.execute("SELECT 1 FROM user_settings WHERE key = ? AND value = ?", (key, value_json)).fetchone() is not None

    def set_setting(self, user_id: str, key: str, value_json: str, now: str, *, only_if_absent: bool = False) -> None:
        self.ensure_user(user_id, now)
        if only_if_absent:
            self.con.execute("INSERT OR IGNORE INTO user_settings (user_id, key, value, updated_at) VALUES (?, ?, ?, ?)",
                             (user_id, key, value_json, now))
        else:
            self.con.execute("INSERT INTO user_settings (user_id, key, value, updated_at) VALUES (?, ?, ?, ?) "
                             "ON CONFLICT(user_id, key) DO UPDATE SET value = excluded.value, "
                             "updated_at = excluded.updated_at", (user_id, key, value_json, now))

    # ---------------- notes ----------------
    def notes_for_work(self, work_id: str, viewer: str) -> list[Note]:
        """Visible to ``viewer`` (own + shared). Book notes first, then by chapter number,
        each oldest first."""
        return [rows.note(r) for r in self.con.execute(
            "SELECT n.* FROM notes n LEFT JOIN sections s ON s.id = n.section_id "
            "WHERE n.work_id = ? AND (n.author_id = ? OR n.shared = 1) "
            "ORDER BY n.section_id IS NOT NULL, s.number, n.created_at, n.rowid", (work_id, viewer))]

    def note(self, note_id: str) -> Note | None:
        r = self.con.execute("SELECT * FROM notes WHERE id = ?", (note_id,)).fetchone()
        return rows.note(r) if r else None

    def save_note(self, n: Note) -> None:
        self.ensure_user(n.author_id, n.created_at)
        self.con.execute(
            "INSERT INTO notes (id, work_id, section_id, block_id, author_id, title, body, shared, created_at, "
            "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
            "section_id = excluded.section_id, block_id = excluded.block_id, title = excluded.title, "
            "body = excluded.body, shared = excluded.shared, updated_at = excluded.updated_at",
            (n.id, n.work_id, n.section_id, n.block_id, n.author_id, n.title, n.body, int(n.shared),
             n.created_at, n.updated_at))

    def delete_note(self, note_id: str) -> None:
        self.con.execute("DELETE FROM notes WHERE id = ?", (note_id,))

    def search_notes(self, viewer: str, text: str) -> list[str]:
        """Ids of works with a visible note whose title or body contains ``text``."""
        pattern = f"%{_escape_like(text)}%"
        return [r[0] for r in self.con.execute(
            "SELECT DISTINCT work_id FROM notes WHERE (author_id = ? OR shared = 1) "
            "AND (title LIKE ? ESCAPE '\\' OR body LIKE ? ESCAPE '\\')", (viewer, pattern, pattern))]
