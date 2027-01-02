"""WorkRepository on SQLite."""

from __future__ import annotations

import json
import sqlite3
from collections import Counter
from dataclasses import asdict

from ....base.ids import legacy_hash
from ....base.models import Render, Section, StageRecord, VoicePreset, Work, WorkSource
from ....base.vocab import Stage
from ....core.legacy.listing import ChapterListing
from ....core.legacy.status import SectionFacts, WorkFacts
from ....core.numbering import Numbering
from ....core.ports.works import Bookmark
from . import bookmarks, choices, catalog_query, legacy_view, numbers, rows, skipped

_LIVE = "removed_at IS NULL"


class SqliteWorkRepository:
    def __init__(self, con: sqlite3.Connection) -> None:
        self.con = con

    # ---------------- works ----------------
    def get_work(self, work_id: str, *, include_removed: bool = False) -> Work | None:
        r = self.con.execute("SELECT * FROM works WHERE id = ?" + ("" if include_removed else f" AND {_LIVE}"),
                             (work_id,)).fetchone()
        return rows.work(r) if r else None

    def list_works(self) -> list[Work]:
        return [rows.work(r) for r in self.con.execute(f"SELECT * FROM works WHERE {_LIVE} ORDER BY created_at, id")]

    def save_work(self, w: Work) -> None:
        d = asdict(w)
        d["kind"], d["acquire_state"], d["visibility"] = w.kind.value, w.acquire_state.value, w.visibility.value
        cols = list(d)
        self.con.execute(
            f"INSERT INTO works ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))}) "
            f"ON CONFLICT(id) DO UPDATE SET {', '.join(f'{c} = excluded.{c}' for c in cols if c != 'id')}",
            tuple(d[c] for c in cols))

    def touch_work(self, work_id: str, now: str) -> None:
        self.con.execute("UPDATE works SET updated_at = ? WHERE id = ?", (now, work_id))

    def remove_work(self, work_id: str, now: str) -> None:
        """Soft-delete the work: it disappears everywhere, its identity is released (so the
        same URL can be added again), and everything hanging off it is deleted, except
        replacement rules, which keep pointing at the removed row (what the old app did)."""
        sec = "SELECT id FROM sections WHERE work_id = ?"
        ent = "SELECT id FROM library_entries WHERE work_id = ?"
        for sql in (
            f"DELETE FROM entry_tags WHERE entry_id IN ({ent})",
            f"DELETE FROM listened_sections WHERE entry_id IN ({ent})",
            f"DELETE FROM progress WHERE entry_id IN ({ent})",
            f"DELETE FROM section_choices WHERE entry_id IN ({ent})",
            f"DELETE FROM ready_ahead WHERE entry_id IN ({ent})",
            "DELETE FROM library_entries WHERE work_id = ?",
            "DELETE FROM notes WHERE work_id = ?",
            f"DELETE FROM jobs WHERE section_id IN ({sec})",
            f"DELETE FROM renders WHERE section_id IN ({sec})",
            f"DELETE FROM stage_records WHERE section_id IN ({sec})",
            f"DELETE FROM term_guesses WHERE section_id IN ({sec})",
            "DELETE FROM hidden_guesses WHERE work_id = ?",
            "DELETE FROM sections WHERE work_id = ?",
            "DELETE FROM queue_order WHERE work_id = ?",
            "DELETE FROM work_sources WHERE work_id = ?",
            "DELETE FROM work_tags WHERE work_id = ?",
            "DELETE FROM given_tags WHERE work_id = ?",
            "DELETE FROM compat_work_state WHERE work_id = ?",
        ):
            self.con.execute(sql, (work_id,))
        self.con.execute("UPDATE works SET removed_at = ?, updated_at = ? WHERE id = ?", (now, now, work_id))

    def sources(self, work_id: str) -> list[WorkSource]:
        return [rows.work_source(r) for r in self.con.execute(
            "SELECT * FROM work_sources WHERE work_id = ? ORDER BY source, identity", (work_id,))]

    def add_source(self, s: WorkSource) -> None:
        self.con.execute("INSERT INTO work_sources (work_id, source, identity, added_url) VALUES (?, ?, ?, ?)",
                         (s.work_id, s.source, s.identity, s.added_url))

    # ---------------- catalog (D12) ----------------
    def catalog(self, user_id: str, **asked) -> tuple[int, list[Work]]:
        return catalog_query.find(self.con, user_id, **asked)

    def bookmarks(self, hosts: list[str], work_id: str | None = None) -> dict[str, Bookmark]:
        return bookmarks.find(self.con, hosts, work_id)

    def tags(self, work_id: str | None = None) -> dict[str, list[str]]:
        return self._tags("work_tags", work_id)

    def given_tags(self, work_id: str | None = None) -> dict[str, list[str]]:
        return self._tags("given_tags", work_id)

    def note_given(self, work_id: str, tags: list[str]) -> None:
        self.con.executemany("INSERT OR IGNORE INTO given_tags (work_id, tag) VALUES (?, ?)", [(work_id, t) for t in tags])

    def _tags(self, table: str, work_id: str | None) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        for id, tag in self.con.execute(f"SELECT work_id, tag FROM {table} WHERE ? IS NULL OR work_id = ? ORDER BY tag", (work_id, work_id)):
            out.setdefault(id, []).append(tag)
        return out

    def set_tags(self, work_id: str, tags: list[str]) -> None:
        self.con.execute("DELETE FROM work_tags WHERE work_id = ?", (work_id,))
        self.con.executemany("INSERT INTO work_tags (work_id, tag) VALUES (?, ?)", [(work_id, t) for t in tags])

    def followers(self, work_id: str) -> list[str]:
        """Users with the work on their shelf (library entry not removed)."""
        return [r[0] for r in self.con.execute(
            "SELECT user_id FROM library_entries WHERE work_id = ? AND removed_at IS NULL ORDER BY user_id", (work_id,))]

    def set_visibility(self, work_id: str, visibility: str, now: str) -> None:
        self.con.execute("UPDATE works SET visibility = ?, updated_at = ? WHERE id = ?", (visibility, now, work_id))

    def find_by_source(self, source: str, identity: str) -> Work | None:
        r = self.con.execute("SELECT w.* FROM works w JOIN work_sources s ON s.work_id = w.id "
                             f"WHERE s.source = ? AND s.identity = ? AND w.{_LIVE}", (source, identity)).fetchone()
        return rows.work(r) if r else None

    # ---------------- sections ----------------
    def sections(self, work_id: str) -> list[Section]:
        return [rows.section(r) for r in self.con.execute(
            f"SELECT * FROM sections WHERE work_id = ? AND {_LIVE} ORDER BY ordinal", (work_id,))]

    def sections_page(self, work_id: str, offset: int, limit: int, *, with_skipped: bool = True,
                      user_id: str | None = None) -> tuple[int, list[Section]]:
        """(how many live sections the work has, one page of them in reading order). ``user_id``: without those this user removed."""
        rest, args = choices.without(user_id)
        of = f"FROM sections s WHERE s.work_id = ? AND {_LIVE}" + ("" if with_skipped else f" AND NOT {skipped.SKIPPED}") + rest
        total = self.con.execute(f"SELECT COUNT(*) {of}", (work_id, *args)).fetchone()[0]
        return total, [rows.section(r) for r in self.con.execute(
            f"SELECT s.* {of} ORDER BY s.ordinal LIMIT ? OFFSET ?", (work_id, *args, limit, offset))]

    def skipped(self, work_id: str, user_id: str | None = None) -> list[Section]:
        return skipped.find(self.con, work_id, user_id)

    def skipped_among(self, section_ids: list[str]) -> set[str]:
        return skipped.among(self.con, json.dumps(section_ids))

    def before_the_start(self, work_id: str) -> int:
        return skipped.before_the_start(self.con, work_id)

    def numbering(self, work_ids: list[str]) -> dict[str, Numbering]:
        return numbers.numbering(self.con, work_ids)

    def place_of(self, work_id: str, n: int, *, with_skipped: bool = True, user_id: str | None = None) -> int:
        return numbers.place_of(self.con, work_id, n, with_skipped=with_skipped, user_id=user_id)

    def lengths(self, work_id: str) -> dict[str, tuple[int | None, float | None]]:
        return {r[0]: (r[1], r[2]) for r in self.con.execute(
            "SELECT s.id, (SELECT r.detail ->> 'chars' FROM stage_records r WHERE r.section_id = s.id AND r.stage = 'acquire'), "
            "(SELECT MAX(r.duration_s) FROM renders r WHERE r.section_id = s.id) FROM sections s "
            "WHERE s.work_id = ? AND s.removed_at IS NULL", (work_id,))}

    def section(self, section_id: str) -> Section | None:
        r = self.con.execute(f"SELECT * FROM sections WHERE id = ? AND {_LIVE}", (section_id,)).fetchone()
        return rows.section(r) if r else None

    def section_by_number(self, work_id: str, number: int) -> Section | None:
        r = self.con.execute(f"SELECT * FROM sections WHERE work_id = ? AND number = ? AND {_LIVE}",
                             (work_id, number)).fetchone()
        return rows.section(r) if r else None

    def last_section(self, work_id: str) -> Section | None:
        """The live section with the highest chapter number (the old app's 'last chapter')."""
        r = self.con.execute(f"SELECT * FROM sections WHERE work_id = ? AND {_LIVE} "
                             "ORDER BY number IS NULL, number DESC, ordinal DESC LIMIT 1", (work_id,)).fetchone()
        return rows.section(r) if r else None

    def section_numbers(self, work_id: str) -> dict[str, int | None]:
        """Chapter number of every section of the work, removed ones included (notes and
        listened marks can point at a removed section)."""
        return {r[0]: r[1] for r in self.con.execute("SELECT id, number FROM sections WHERE work_id = ?", (work_id,))}

    def add_section(self, s: Section) -> None:
        d = asdict(s)
        self.con.execute(f"INSERT INTO sections ({', '.join(d)}) VALUES ({', '.join('?' * len(d))})", tuple(d.values()))

    def next_ordinal(self, work_id: str) -> int:
        return self.con.execute("SELECT COALESCE(MAX(ordinal), 0) + 1 FROM sections WHERE work_id = ?",
                                (work_id,)).fetchone()[0]

    def set_translated_title(self, section_id: str, title: str | None) -> None:
        self.con.execute("UPDATE sections SET title_translated = ? WHERE id = ?", (title, section_id))

    def translated_titles(self, work_id: str) -> list[tuple[str, str | None, str | None]]:
        """(section id, title, English title) of the work's translated sections, in reading order."""
        return [tuple(r) for r in self.con.execute(
            "SELECT s.id, s.title, s.title_translated FROM sections s JOIN stage_records r ON r.section_id = s.id "
            "AND r.stage = 'translate' AND r.state = 'done' WHERE s.work_id = ? AND s.removed_at IS NULL ORDER BY s.ordinal",
            (work_id,))]

    def remove_section(self, section_id: str, now: str) -> None:
        """Soft-delete: the section leaves every listing; its jobs, renders and stage records
        go; listened marks and notes keep pointing at it (what the old app did)."""
        for sql in ("DELETE FROM jobs WHERE section_id = ?", "DELETE FROM renders WHERE section_id = ?",
                    "DELETE FROM stage_records WHERE section_id = ?"):
            self.con.execute(sql, (section_id,))
        self.con.execute("UPDATE sections SET removed_at = ? WHERE id = ?", (now, section_id))

    # ---------------- stage state ----------------
    def stage_record(self, section_id: str, stage: Stage) -> StageRecord | None:
        r = self.con.execute("SELECT * FROM stage_records WHERE section_id = ? AND stage = ?",
                             (section_id, Stage(stage).value)).fetchone()
        return rows.stage_record(r) if r else None

    def stage_records(self, section_ids: list[str]) -> dict[tuple[str, Stage], StageRecord]:
        return {(r["section_id"], Stage(r["stage"])): rows.stage_record(r) for r in self.con.execute(
            "SELECT sr.* FROM json_each(?) x CROSS JOIN stage_records sr ON sr.section_id = x.value",
            (json.dumps(section_ids),))}

    def input_hashes(self, work_id: str, stages: tuple[Stage, ...]) -> dict[tuple[str, Stage], str]:
        """Just the input hashes of some stages for a work's sections (cheap: no detail parsing)."""
        marks = ", ".join("?" * len(stages))
        return {(r[0], Stage(r[1])): r[2] for r in self.con.execute(
            # CROSS JOIN pins the join order: drive from the work's sections, not a stage-wide index scan
            f"SELECT sr.section_id, sr.stage, sr.input_hash FROM sections s CROSS JOIN stage_records sr "
            f"ON sr.section_id = s.id WHERE s.work_id = ? AND sr.stage IN ({marks})", (work_id, *[Stage(x).value for x in stages]))}

    def record_stage(self, rec: StageRecord) -> None:
        self.con.execute(
            "INSERT INTO stage_records (section_id, stage, state, input_hash, config_hash, output_hash, output_key, "
            "detail, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(section_id, stage) DO UPDATE SET "
            "state = excluded.state, input_hash = excluded.input_hash, config_hash = excluded.config_hash, "
            "output_hash = excluded.output_hash, output_key = excluded.output_key, detail = excluded.detail, "
            "updated_at = excluded.updated_at",
            (rec.section_id, rec.stage.value, rec.state.value, rec.input_hash, rec.config_hash, rec.output_hash,
             rec.output_key, json.dumps(rec.detail, sort_keys=True) if rec.detail else None, rec.updated_at))

    def latest_render(self, section_id: str, preset: str | None = None) -> Render | None:
        return self.latest_renders([section_id], preset).get(section_id)

    def latest_renders(self, section_ids: list[str], preset: str | None = None) -> dict[str, Render]:
        out: dict[str, Render] = {}
        for r in self.con.execute("SELECT r.* FROM json_each(?) x CROSS JOIN renders r ON r.section_id = x.value "
                                  "WHERE ? IS NULL OR r.preset_hash = ? ORDER BY r.section_id, r.created_at, r.preset_hash",
                                  (json.dumps(section_ids), preset, preset)):
            out[r["section_id"]] = rows.render(r)
        return out

    def renders(self, section_id: str) -> list[Render]:
        return [rows.render(r) for r in self.con.execute("SELECT * FROM renders WHERE section_id = ?", (section_id,))]

    def narrations(self, work_id: str) -> dict[str, tuple[int, float]]:
        """Per voice preset: how many live sections it has narrated, and their seconds. The one narrated last comes first."""
        return {r[0]: (r[1], r[2]) for r in self.con.execute(
            "SELECT r.preset_hash, COUNT(*), COALESCE(SUM(r.duration_s), 0) FROM sections s CROSS JOIN renders r "
            "ON r.section_id = s.id WHERE s.work_id = ? AND s.removed_at IS NULL GROUP BY 1 "
            "ORDER BY MAX(r.created_at) DESC, 1", (work_id,))}

    def ready_for_narration(self, work_id: str, preset: str) -> list[tuple[str, str, int]]:
        """(section id, input hash, ordinal) of what this preset hasn't narrated and isn't going to, though its text
        is ready: another voice has it or will, or its last try failed."""
        return [tuple(r) for r in self.con.execute(
            "SELECT s.id, COALESCE(p.output_hash, p.input_hash, ?), s.ordinal FROM sections s LEFT JOIN stage_records p "
            "ON p.section_id = s.id AND p.stage = 'speech_prep' AND p.state = 'done' WHERE s.work_id = ? AND s.removed_at IS NULL "
            "AND (p.section_id IS NOT NULL OR EXISTS (SELECT 1 FROM renders r WHERE r.section_id = s.id)) "       # old audio
            "AND NOT EXISTS (SELECT 1 FROM renders r WHERE r.section_id = s.id AND r.preset_hash = ?) "
            "AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.section_id = s.id AND j.state IN ('pending', 'leased') "
            "AND j.render_key IN ('', ?)) ORDER BY s.ordinal", (legacy_hash(None), work_id, preset, preset))]

    def not_narrated_yet(self, added_by: str) -> list[Work]:
        """The works this user added of which nothing has been narrated."""
        return [rows.work(r) for r in self.con.execute(
            "SELECT * FROM works w WHERE added_by = ? AND removed_at IS NULL AND NOT EXISTS (SELECT 1 FROM sections s "
            "CROSS JOIN renders r ON r.section_id = s.id WHERE s.work_id = w.id)", (added_by,))]

    def preset(self, preset_hash: str) -> VoicePreset | None:
        r = self.con.execute("SELECT body FROM voice_presets WHERE hash = ?", (preset_hash,)).fetchone()
        return VoicePreset.from_dict(json.loads(r[0])) if r else None

    def presets(self) -> dict[str, VoicePreset]:
        return {h: VoicePreset.from_dict(json.loads(body)) for h, body in self.con.execute("SELECT hash, body FROM voice_presets")}

    def save_render(self, rd: Render) -> None:
        self.con.execute(
            "INSERT INTO renders (section_id, preset_hash, input_hash, audio_key, duration_s, bytes, alignment, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(section_id, preset_hash) DO UPDATE SET "
            "input_hash = excluded.input_hash, audio_key = excluded.audio_key, duration_s = excluded.duration_s, "
            "bytes = excluded.bytes, alignment = excluded.alignment, created_at = excluded.created_at",
            (rd.section_id, rd.preset_hash, rd.input_hash, rd.audio_key, rd.duration_s, rd.bytes,
             rd.alignment.value, rd.created_at))

    def ensure_preset(self, preset: VoicePreset, now: str) -> str:
        self.con.execute("INSERT OR IGNORE INTO voice_presets (hash, name, body, created_at) VALUES (?, ?, ?, ?)",
                         (preset.hash, preset.name, json.dumps(preset.to_dict(), sort_keys=True), now))
        return preset.hash

    # ---------------- facts ----------------
    def section_facts(self, *, work_id: str | None = None, section_id: str | None = None,
                      preset: str | None = None) -> dict[str, SectionFacts]:
        return legacy_view.section_facts(self.con, work_id=work_id, section_id=section_id, preset=preset)

    def statuses(self, *, work_id: str | None = None, section_id: str | None = None,
                 section_ids: list[str] | None = None, preset: str | None = None) -> dict[str, str]:
        return legacy_view.statuses(self.con, work_id=work_id, section_id=section_id, section_ids=section_ids,
                                    live_only=section_id is None, preset=preset)

    def status_counts(self, work_ids: list[str], presets: dict[str, str | None] | None = None, *, fetching: bool = False,
                      user_id: str | None = None, wanted: bool = False) -> dict[str, Counter]:
        rest = choices.without(user_id, unwanted=wanted)
        counts = legacy_view.status_counts(self.con, work_ids, presets, rest)
        for work_id, n in skipped.being_fetched(self.con, work_ids, rest).items() if fetching else ():
            counts[work_id] += Counter(fetching=n)
            counts[work_id] -= Counter(pending=n)
        return counts

    def chapter_listing(self, work_id: str, number: int | None = None, preset: str | None = None) -> list[ChapterListing]:
        return legacy_view.chapter_listing(self.con, work_id, number, preset)

    def work_facts(self, work_id: str | None = None) -> dict[str, WorkFacts]:
        return legacy_view.work_facts(self.con, work_id)
