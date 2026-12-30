"""Re-attach chapter source files that have no section (bug 17 recovery, migration 0004).

The old app could delete chapter rows while leaving their ``chapter_NNNN.zh.txt`` behind
(dismissing an interrupted job after a restart, phase 0 bug 1). A user deleting a chapter
removed its text files too, so a source file without a row was never deliberately deleted.

For every live work with a folder under ``legacy_novels``: each non-empty
``chapter_NNNN.zh.txt`` whose number has no section (live or removed) becomes a section with
``acquire`` and ``normalize`` done (old status: scraped), no title and no source URL. If the
work is queued, it also gets a pending translate job, as imported scraped chapters do.
Ordinals of the work are renumbered by chapter number so recovered chapters fall into place.
Everything recovered is listed in the report.

Folders that don't belong to a live work (merged-away copies, deleted novels) are counted,
not recovered: their numbers may already exist in the winner, and deleted novels stay deleted.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
from pathlib import Path
from typing import Any

from .....base.ids import stable_id
from .plan import LEGACY, text_key

ZH_FILE = re.compile(r"^chapter_(\d+)\.zh\.txt$")


def _list_sources(folder: Path) -> tuple[dict[int, int], set[int], set[int]]:
    """chapter number -> size of its .zh.txt; plus the numbers that have .en.txt / .mp3."""
    zh, en, mp3 = {}, set(), set()
    with os.scandir(folder) as it:
        for e in it:
            m = ZH_FILE.match(e.name)
            if m:
                zh[int(m.group(1))] = e.stat().st_size
                continue
            m = re.match(r"^chapter_(\d+)\.(en\.txt|mp3)$", e.name)
            if m:
                (en if m.group(2) == "en.txt" else mp3).add(int(m.group(1)))
    return zh, en, mp3


def recover_orphan_sources(con: sqlite3.Connection, root: Path, now: str) -> dict[str, Any]:
    live = {r[0]: r[1] for r in con.execute(
        "SELECT w.id, q.work_id IS NOT NULL FROM works w LEFT JOIN queue_order q ON q.work_id = w.id "
        "WHERE w.removed_at IS NULL")}
    old_novels = {r[0] for r in con.execute("SELECT id FROM legacy_novels")}
    report: dict[str, Any] = {"folder": str(root), "works": {}, "total_recovered": 0,
                              "skipped_empty_files": 0, "skipped_folders": {"merged_or_removed_work": 0,
                                                                            "no_such_novel": 0}}
    for entry in sorted(os.scandir(root), key=lambda e: e.name):
        if not entry.is_dir():
            continue
        wid = entry.name
        if wid not in live:
            report["skipped_folders"]["merged_or_removed_work" if wid in old_novels else "no_such_novel"] += 1
            continue
        zh, en, mp3 = _list_sources(Path(entry.path))
        known = {r[0] for r in con.execute("SELECT number FROM sections WHERE work_id = ? AND number IS NOT NULL",
                                           (wid,))}
        candidates = sorted(set(zh) - known)
        empty = [n for n in candidates if zh[n] == 0]
        report["skipped_empty_files"] += len(empty)
        missing = [n for n in candidates if zh[n] > 0]
        if not missing:
            continue
        for n in missing:
            sid = stable_id("recovered-section", wid, n)
            con.execute("INSERT INTO sections (id, work_id, ordinal, number, label, title, title_translated, "
                        "source_ref, created_at) VALUES (?, ?, ?, ?, NULL, NULL, NULL, NULL, ?)",
                        (sid, wid, -n, n, now))   # temporary ordinal; renumbered below
            key = text_key(wid, n, "zh")
            detail = json.dumps({"recovered": "source file without a chapter row (bug 17)"}, sort_keys=True)
            for stage in ("acquire", "normalize"):
                con.execute("INSERT INTO stage_records (section_id, stage, state, input_hash, config_hash, output_hash, "
                            "output_key, detail, updated_at) VALUES (?, ?, 'done', ?, ?, NULL, ?, ?, ?)",
                            (sid, stage, LEGACY, LEGACY, key, detail, now))
            if live[wid]:
                con.execute("INSERT INTO jobs (id, section_id, stage, render_key, pool, state, priority_hint, attempts, "
                            "input_hash, config_hash, created_at, updated_at) "
                            "VALUES (?, ?, 'translate', '', 'translate', 'pending', 0, 0, ?, ?, ?, ?)",
                            (stable_id("job", sid, "translate", ""), sid, LEGACY, LEGACY, now, now))
        _renumber(con, wid)
        con.execute("UPDATE compat_work_state SET total_chapters = total_chapters + ? WHERE work_id = ?",
                    (len(missing), wid))
        report["works"][wid] = {
            "recovered": len(missing), "numbers": _ranges(missing),
            "with_en_txt": len(set(missing) & en), "with_mp3": len(set(missing) & mp3),
            "queued": bool(live[wid]),
        }
        report["total_recovered"] += len(missing)
    return report


def _renumber(con: sqlite3.Connection, work_id: str) -> None:
    """Ordinals 1..n by chapter number (sections without a number keep their relative place
    at the end). Two passes so UNIQUE(work_id, ordinal) never sees a clash."""
    rows = con.execute("SELECT id, number, ordinal FROM sections WHERE work_id = ?", (work_id,)).fetchall()
    order = sorted(rows, key=lambda r: (r[1] is None, r[1] if r[1] is not None else 0, abs(r[2])))
    con.execute("UPDATE sections SET ordinal = -1000000 - ordinal WHERE work_id = ?", (work_id,))
    con.executemany("UPDATE sections SET ordinal = ? WHERE id = ?", [(i, r[0]) for i, r in enumerate(order, 1)])


def _ranges(nums: list[int]) -> str:
    """[1, 2, 3, 7, 9, 10] -> '1-3, 7, 9-10'."""
    out, start, prev = [], None, None
    for n in sorted(nums):
        if start is None:
            start = prev = n
        elif n == prev + 1:
            prev = n
        else:
            out.append(f"{start}-{prev}" if start != prev else str(start))
            start = prev = n
    if start is not None:
        out.append(f"{start}-{prev}" if start != prev else str(start))
    return ", ".join(out)
