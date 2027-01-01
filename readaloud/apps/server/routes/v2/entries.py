"""A library entry as /api/v2 shows it: what a shelf needs to draw the book, without asking again."""

from __future__ import annotations


def cover_url(work) -> str | None:
    return f"/api/v2/works/{work.id}/cover" if work.cover_key else None


def reading_out(d, work_id: str) -> dict | None:
    """How far a scan is that is being read now."""
    progress = d.scans.progress.get(work_id)
    return {"done": progress[0], "of": progress[1]} if progress else None


def progress_out(view, numbering) -> dict | None:
    if view is None:
        return None
    p = view.progress
    return {"section_id": p.section_id, "number": view.number, "shown_number": numbering.shown(view.number), "position_s": p.position_s, "speed": p.speed,
            "block_id": p.block_id, "updated_at": p.updated_at}


def entry_out(entry, work, progress, counts, numbering, bookmark=None, catalog_tags=(), problem=None) -> dict:
    return {"work_id": entry.work_id, "title": work.title, "original_title": work.original_title,
            "source_lang": work.source_lang, "kind": work.kind.value, "acquire_state": work.acquire_state.value, "visibility": work.visibility.value,
            "cover_url": cover_url(work),
            "bookmark": {"site": bookmark.source, "url": bookmark.url, "supported": bookmark.supported} if bookmark else None,
            "added_at": entry.added_at, "tags": list(entry.tags), "catalog_tags": list(catalog_tags),
            "preset_hash": entry.preset_hash, "progress": progress_out(progress, numbering), "sections": sum(counts.values()),
            "number_offset": numbering.offset, "last_number": numbering.last,
            "status_counts": dict(counts), "problem": problem}
