"""SQL for filling in missing chapter addresses (migration 0006 and the ``backfill_urls`` CLI).

The matching rule is ``core/sources/url_backfill.py``. ``lookup(book_url)`` is passed in by the
app layer (it fetches the site's chapter list through the source adapter); it returns the list,
or raises if the site has none or can't be reached, which is reported for that work. Only
sections whose ``source_ref`` is still NULL are written; nothing else changes.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Callable

from ....core.ports.source import TocEntry
from ....core.sources.url_backfill import SectionRef, plan_backfill

Lookup = Callable[[str], list[TocEntry]]


def works_missing_urls(con: sqlite3.Connection, work_id: str | None = None) -> list[dict[str, Any]]:
    sql = ("SELECT w.id, w.title, ws.source, ws.identity, COUNT(*) AS missing FROM sections s "
           "JOIN works w ON w.id = s.work_id LEFT JOIN work_sources ws ON ws.work_id = w.id "
           "WHERE s.source_ref IS NULL AND s.removed_at IS NULL AND w.removed_at IS NULL")
    args: list = []
    if work_id:
        sql += " AND w.id = ?"
        args.append(work_id)
    sql += " GROUP BY w.id, ws.source, ws.identity ORDER BY w.id"
    return [{"work_id": r[0], "title": r[1], "source": r[2], "book_url": r[3], "missing": r[4]}
            for r in con.execute(sql, args)]


def _sections(con: sqlite3.Connection, work_id: str) -> list[SectionRef]:
    return [SectionRef(r[0], r[1], r[2], r[3]) for r in con.execute(
        "SELECT id, number, title, source_ref FROM sections WHERE work_id = ? AND removed_at IS NULL "
        "AND number IS NOT NULL ORDER BY number", (work_id,))]


def backfill_source_urls(con: sqlite3.Connection, lookup: Lookup, *, work_id: str | None = None,
                         apply: bool = True, list_limit: int = 50) -> dict[str, Any]:
    """Plan (and with ``apply``, write) the missing addresses of every work that has some."""
    report: dict[str, Any] = {"works": {}, "total_missing": 0, "total_filled": 0, "total_unmatched": 0,
                              "applied": apply}
    for w in works_missing_urls(con, work_id):
        entry: dict[str, Any] = {"title": w["title"], "source": w["source"], "book_url": w["book_url"],
                                 "missing": w["missing"]}
        report["works"][w["work_id"]] = entry
        report["total_missing"] += w["missing"]
        if not w["book_url"]:
            entry.update(filled=0, unmatched=w["missing"], error="the work has no source address")
            report["total_unmatched"] += w["missing"]
            continue
        try:
            toc = lookup(w["book_url"])
        except Exception as e:                  # no chapter list, site down, layout changed
            entry.update(filled=0, unmatched=w["missing"], error=f"{type(e).__name__}: {e}")
            report["total_unmatched"] += w["missing"]
            continue
        plan = plan_backfill(_sections(con, w["work_id"]), toc)
        if apply:
            con.executemany("UPDATE sections SET source_ref = ? WHERE id = ? AND source_ref IS NULL",
                            [(url, sid) for sid, _, url, _ in plan.filled])
        numbers = [n for _, n, _, _ in plan.filled]
        entry.update(list_entries=len(toc), anchors=plan.anchors, offsets=plan.offsets, filled=len(plan.filled),
                     filled_numbers=_ranges(numbers), unmatched=len(plan.unmatched),
                     unmatched_list=[{"number": n, "reason": r} for _, n, r in plan.unmatched[:list_limit]],
                     last_list_entry={"position": len(toc) - 1, "url": toc[-1].url, "title": toc[-1].title})
        report["total_filled"] += len(plan.filled)
        report["total_unmatched"] += len(plan.unmatched)
    return report


def _ranges(numbers: list[int]) -> list[str]:
    out, start, prev = [], None, None
    for n in sorted(numbers):
        if start is None:
            start = prev = n
        elif n == prev + 1:
            prev = n
        else:
            out.append(f"{start}-{prev}" if start != prev else str(start))
            start = prev = n
    if start is not None:
        out.append(f"{start}-{prev}" if start != prev else str(start))
    return out
