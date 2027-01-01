"""A web book's title, cover and genre, taken from its page on the site: what the old app did before
fetching the chapters. Only fills in what is missing, so a title someone typed stays, and so does a genre someone took off."""

from __future__ import annotations

import logging
from dataclasses import replace

from ...core.covers import MAX_BYTES, picture_type
from ...core.given_tags import genre_tags, has_genre
from ...core.ports.source import SiteBusy, SourceError, SourceRefused
from ...core.titles import needs_english
from ...core.uploads import unsupported
from .deps import ServerDeps
from .give_tags import give_tags

log = logging.getLogger(__name__)
UNTITLED = "Untitled Novel"


def _title_missing(work) -> bool:
    return work.title in ("", UNTITLED)


def _original_missing(work) -> bool:
    """The first app kept only the English title of a translated book."""
    return work.needs_translation and not work.original_title


def incomplete(d: ServerDeps) -> list[tuple[str, str]]:
    """Web books without a title, original title, cover or genre: (work id, the URL it was added with).
    Not bookmarks: their sites are left alone until somebody retries them."""
    with d.store.reading() as s:
        links, given = s.works.bookmarks(d.known_hosts), s.works.given_tags()
        works = [w for w in s.works.list_works() if not w.kind.is_upload
                 and (w.cover_key is None or _title_missing(w) or _original_missing(w) or not has_genre(given.get(w.id, ())))]
        sources = {w.id: s.works.sources(w.id) for w in works if w.id not in links}
    return [(id, known[0].added_url or known[0].identity) for id, known in sources.items() if known]


async def fill_in(d: ServerDeps, source, work_id: str, *, needed_only: bool = False) -> bool:
    """True if the site was asked. A site that fails here doesn't stop the chapters, unless it is the one to say which
    language they are in, or is busy. ``needed_only``: the title and language, for a site that was busy: a picture it never
    gives mustn't keep the chapters waiting."""
    with d.store.reading() as s:
        work, known = s.works.get_work(work_id), s.works.sources(work_id)
        plain = not has_genre(s.works.given_tags(work_id).get(work_id, ()))
        unread = s.works.last_section(work_id) is None
    can = source.capabilities
    ask_language = can.tells_language and unread and work is not None and not work.author     # the same page names the author
    nice_to_have = not needed_only and work is not None and (
        _original_missing(work) or (work.cover_key is None and can.has_cover) or (plain and can.has_genres))
    if work is None or not known or not (ask_language or _title_missing(work) or nice_to_have):
        return False
    try:
        info = await source.work_info(known[0].added_url or known[0].identity)
    except Exception as e:
        if ask_language or isinstance(e, SiteBusy):
            raise
        log.warning("no book page for %s: %s", work_id, e)
        return True
    if ask_language:
        if info.language is None:
            raise SourceError("the page doesn't say which language the book is in")
        if (why := unsupported(info.language, d.uploads.languages)) is not None:
            raise SourceRefused(why)
    cover_key = busy = None
    if info.cover_url and work.cover_key is None and not needed_only:
        try:
            cover_key = _store(d, work_id, await source.fetch_cover(info.cover_url))
        except Exception as e:
            log.warning("no cover for %s: %s", work_id, e)
            busy = e if isinstance(e, SiteBusy) else None
    with d.store.session() as s:
        work = s.works.get_work(work_id)                 # it may have been renamed or removed meanwhile
        if work is not None:
            if ask_language:
                work = replace(work, source_lang=info.language)
            named = {}
            if info.title and _title_missing(work):
                named = {"title": info.title, "original_title": work.original_title or (info.title if work.needs_translation else None)}
            elif _original_missing(work) and needs_english(info.title, None):    # not the title of an error page
                named = {"original_title": info.title}
            if info.author and not work.author:
                named["author"] = info.author
            if named or cover_key or ask_language:
                s.works.save_work(replace(work, cover_key=work.cover_key or cover_key, updated_at=d.now(), **named))
            genres = genre_tags(info.genres)
            give_tags(s, work_id, genres)
            if info.genres and not genres:
                log.info("no English for the genre of %s: %s", work_id, ", ".join(info.genres))
    if busy:                                             # what the page said is kept
        raise busy
    return True


def _store(d: ServerDeps, work_id: str, data: bytes) -> str:
    kind = picture_type(data)
    if kind is None or len(data) > MAX_BYTES:
        raise ValueError(f"not a usable picture ({len(data)} bytes)")
    key = d.files.cover_key(work_id, kind)
    d.files.write_bytes(key, data)
    return key
