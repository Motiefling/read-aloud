"""sqlite3.Row <-> domain model conversion."""

from __future__ import annotations

import json
import sqlite3

from ....base.models import (LibraryEntry, Note, Progress, Render, ReplacementRule, Section, StageRecord,
                             Work, WorkSource)
from ....base.vocab import AcquireState, Alignment, Stage, StageState, Visibility, WorkKind


def work(r: sqlite3.Row) -> Work:
    return Work(id=r["id"], title=r["title"], original_title=r["original_title"], author=r["author"],
                source_lang=r["source_lang"], target_lang=r["target_lang"], kind=WorkKind(r["kind"]),
                cover_key=r["cover_key"], acquire_state=AcquireState(r["acquire_state"]),
                created_at=r["created_at"], updated_at=r["updated_at"], removed_at=r["removed_at"],
                **({"visibility": Visibility(r["visibility"]), "added_by": r["added_by"]}
                   if "visibility" in r.keys() else {}))   # before migration 0008: defaults


def work_source(r: sqlite3.Row) -> WorkSource:
    return WorkSource(work_id=r["work_id"], source=r["source"], identity=r["identity"], added_url=r["added_url"])


def section(r: sqlite3.Row) -> Section:
    return Section(id=r["id"], work_id=r["work_id"], ordinal=r["ordinal"], number=r["number"], label=r["label"],
                   title=r["title"], title_translated=r["title_translated"], source_ref=r["source_ref"],
                   created_at=r["created_at"], removed_at=r["removed_at"])


def stage_record(r: sqlite3.Row) -> StageRecord:
    return StageRecord(section_id=r["section_id"], stage=Stage(r["stage"]), state=StageState(r["state"]),
                       input_hash=r["input_hash"], config_hash=r["config_hash"], output_hash=r["output_hash"],
                       output_key=r["output_key"], detail=json.loads(r["detail"]) if r["detail"] else {},
                       updated_at=r["updated_at"])


def render(r: sqlite3.Row) -> Render:
    return Render(section_id=r["section_id"], preset_hash=r["preset_hash"], input_hash=r["input_hash"],
                  audio_key=r["audio_key"], duration_s=r["duration_s"], bytes=r["bytes"],
                  alignment=Alignment(r["alignment"]), created_at=r["created_at"])


def rule(r: sqlite3.Row) -> ReplacementRule:
    return ReplacementRule(id=r["id"], stage=Stage(r["stage"]), work_id=r["work_id"], find_text=r["find_text"],
                           replace_text=r["replace_text"], created_by=r["created_by"],
                           created_at=r["created_at"], updated_at=r["updated_at"])


def entry(r: sqlite3.Row, tags: tuple[str, ...] = ()) -> LibraryEntry:
    return LibraryEntry(id=r["id"], user_id=r["user_id"], work_id=r["work_id"], preset_hash=r["preset_hash"],
                        added_at=r["added_at"], tags=tags,
                        removed_at=r["removed_at"] if "removed_at" in r.keys() else None)


def progress(r: sqlite3.Row) -> Progress:
    return Progress(entry_id=r["entry_id"], section_id=r["section_id"], position_s=r["position_s"],
                    block_id=r["block_id"], speed=r["speed"], updated_at=r["updated_at"])


def note(r: sqlite3.Row) -> Note:
    return Note(id=r["id"], work_id=r["work_id"], section_id=r["section_id"], block_id=r["block_id"],
                author_id=r["author_id"], title=r["title"], body=r["body"], shared=bool(r["shared"]),
                created_at=r["created_at"], updated_at=r["updated_at"])
