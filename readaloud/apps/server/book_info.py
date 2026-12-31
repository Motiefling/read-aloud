"""A web book's title, cover and genres, taken from its page on the site: what the old app did before
fetching the chapters. Only fills in what is missing, so a title someone typed stays."""

from __future__ import annotations

import logging
from dataclasses import replace

from ...core.covers import MAX_BYTES, picture_type
from ...core.genres import english
from .deps import ServerDeps

log = logging.getLogger(__name__)
UNTITLED = "Untitled Novel"


def _title_missing(work) -> bool:
    return work.title in ("", UNTITLED)


def incomplete(d: ServerDeps) -> list[tuple[str, str]]:
    """Web books without a title, cover or genres: (work id, the URL it was added with)."""
    with d.store.reading() as s:
        plain = s.works.without_genres()
        works = [w for w in s.works.list_works()
                 if not w.kind.is_upload and (w.cover_key is None or _title_missing(w) or w.id in plain)]
        sources = {w.id: s.works.sources(w.id) for w in works}
    return [(id, known[0].added_url or known[0].identity) for id, known in sources.items() if known]


async def fill_in(d: ServerDeps, source, work_id: str) -> bool:
    """True if the site was asked. A site that fails here doesn't stop the chapters."""
    with d.store.reading() as s:
        work, known = s.works.get_work(work_id), s.works.sources(work_id)
        plain = work_id in s.works.without_genres()
    can = source.capabilities
    if work is None or not known or not (_title_missing(work) or (work.cover_key is None and can.has_cover)
                                         or (plain and can.has_genres)):
        return False
    try:
        info = await source.work_info(known[0].added_url or known[0].identity)
    except Exception as e:
        log.warning("no book page for %s: %s", work_id, e)
        return True
    cover_key = None
    if info.cover_url and work.cover_key is None:
        try:
            cover_key = _store(d, work_id, await source.fetch_cover(info.cover_url))
        except Exception as e:
            log.warning("no cover for %s: %s", work_id, e)
    with d.store.session() as s:
        work = s.works.get_work(work_id)                 # it may have been renamed or removed meanwhile
        if work is not None:
            named = {}
            if info.title:
                named = {"original_title": work.original_title or info.title} | ({"title": info.title} if _title_missing(work) else {})
            s.works.save_work(replace(work, cover_key=work.cover_key or cover_key, updated_at=d.now(), **named))
            if plain:
                s.works.add_genres(work_id, info.genres)
                if info.genres and not english(info.genres):
                    log.info("no English for the genres of %s: %s", work_id, ", ".join(info.genres))
    return True


def _store(d: ServerDeps, work_id: str, data: bytes) -> str:
    kind = picture_type(data)
    if kind is None or len(data) > MAX_BYTES:
        raise ValueError(f"not a usable picture ({len(data)} bytes)")
    key = d.files.cover_key(work_id, kind)
    d.files.write_bytes(key, data)
    return key
