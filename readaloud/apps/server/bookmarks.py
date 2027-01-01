"""Links to novels on sites that can't be read (DESIGN_LOG D46): kept on the shelf, without fetching or queueing anything,
until somebody tries them again."""

from __future__ import annotations

from dataclasses import replace

from ...base.ids import new_id
from ...base.models import Work, WorkSource
from ...base.vocab import AcquireState, Visibility, WorkKind
from ...core.catalog import can_see, default_visibility, visibility_change_refused
from ...core.given_tags import kind_tags
from ...core.ports.source import BookLink, SourceRefused
from ...core.ports.works import Bookmark
from ...core.sources.identity import bookmark_url, canonical_url, source_of
from ...core.tags import joined
from .ahead import rest_first
from .book_info import UNTITLED
from .deps import ServerDeps
from .give_tags import give_tags
from .narration import start_narration
from .same_book import book_at, give_address


def bookmarks(s, d: ServerDeps) -> dict[str, Bookmark]:
    return s.works.bookmarks(d.known_hosts)


def bookmark(s, d: ServerDeps, work_id: str) -> Bookmark | None:
    return s.works.bookmarks(d.known_hosts, work_id).get(work_id)


def keep(s, d: ServerDeps, uid: str, url: str, title: str | None, now: str) -> tuple[Work, bool] | None:
    """Put a link on their shelf: (the work, whether somebody had kept it before). None: it is somebody's private one."""
    site, identity = source_of(url), bookmark_url(url)
    work = s.works.find_by_source(site, identity) or _from_the_old_app(s, site, url)
    known = work is not None
    if known and not can_see(work, uid):
        return None
    s.library.ensure_user(uid, now)
    if work is None:
        # "failed" is what the old app left such a book in, and the only state in which nothing is on its way.
        work = Work(id=new_id(), title=title or UNTITLED, source_lang=d.legacy_source_lang, kind=WorkKind.WEB_SERIAL,
                    acquire_state=AcquireState.FAILED, created_at=now, updated_at=now,
                    visibility=default_visibility(WorkKind.WEB_SERIAL), added_by=uid)
        s.works.save_work(work)
        s.works.add_source(WorkSource(work.id, site, identity, url))
        give_tags(s, work.id, kind_tags(work.kind))
    elif title and work.title in ("", UNTITLED):
        work = replace(work, title=title, updated_at=now)
        s.works.save_work(work)
    s.library.add_entry(uid, work.id, now)
    return work, known


def _from_the_old_app(s, site: str, url: str) -> Work | None:
    """It left out what comes after a "?", so that has to be compared too."""
    work = s.works.find_by_source(site, canonical_url(url))
    return work if work and any(bookmark_url(x.added_url or x.identity) == bookmark_url(url) for x in s.works.sources(work.id)) else None


def try_again(s, d: ServerDeps, uid: str, work_id: str, now: str) -> bool | None:
    """Fetch a book from their shelf that has no chapters. False: its site still can't be read. None: there is nothing
    to try (it isn't on their shelf, or its chapters are here or on their way)."""
    work, entry = s.works.get_work(work_id), s.library.entry(uid, work_id)
    if (work is None or entry is None or entry.removed_at or not can_see(work, uid) or work.kind.is_upload
            or work.acquire_state is not AcquireState.FAILED or s.works.last_section(work_id) is not None):
        return None
    source = s.works.sources(work_id)[0]
    url = source.added_url or source.identity
    site, hosts = source_of(url, d.site_aliases), d.known_hosts
    if d.acquire_source is None or (hosts and site not in hosts):
        return False
    try:
        link = d.read_link(url)
    except SourceRefused:                                # the site is known by now, but this is no book of it
        return False
    url = link.address
    identity, full = canonical_url(url, d.site_aliases), bookmark_url(url, d.site_aliases)
    same = book_at(s, d, uid, url)
    if same is None:
        if identity == full:                             # from now on it is a book like any other from this site
            give_address(s, d, uid, work_id, url)
    elif (same.id != work_id                             # somebody added the book itself meanwhile
          and any(bookmark_url(x.added_url or x.identity, d.site_aliases) == full for x in s.works.sources(same.id))):
        kept = s.library.add_entry(uid, same.id, now)
        tags, own, there = s.works.tags(work_id).get(work_id, []), entry.tags, s.works.tags(same.id).get(same.id, [])
        if work.visibility is Visibility.PRIVATE:        # nobody else saw these, and nobody else should now
            tags, own = [], (*own, *(t for t in tags if t not in there))
        s.works.set_tags(same.id, joined(there, tags))
        s.library.set_tags(kept.id, joined(kept.tags, own))
        s.library.remove_entry(uid, work_id, now)
        try_again(s, d, uid, same.id, now)               # it may have failed too
        return True
    _fetch(s, d, uid, as_its_site_has_it(s, uid, work, link), url, now)
    return True


def as_its_site_has_it(s, uid: str, work: Work, link: BookLink, *, share: bool = False) -> Work:
    """A bookmark is taken for a web novel, whatever its site has. So one that only this person has may become private."""
    if share and work.added_by == uid:
        work = replace(work, visibility=Visibility.CATALOG)
    if work.kind is link.kind:
        return work
    wrong = kind_tags(work.kind)
    s.works.set_tags(work.id, [t for t in s.works.tags(work.id).get(work.id, []) if t not in wrong])
    give_tags(s, work.id, kind_tags(link.kind))
    others = [u for u in s.works.followers(work.id) if u != uid]
    if not share and visibility_change_refused(work, uid, default_visibility(link.kind), len(others)) is None:
        work = replace(work, visibility=default_visibility(link.kind))
    return replace(work, kind=link.kind, source_lang=link.language or work.source_lang)


def _fetch(s, d: ServerDeps, uid: str, work: Work, url: str, now: str) -> None:
    from .routes.compat.common import ensure_queued, set_activity      # it imports what imports this

    s.works.save_work(replace(work, acquire_state=AcquireState.PENDING, updated_at=now))
    if s.library.entry(uid, work.id).preset_hash is None:
        start_narration(s, d, uid, work.id, now)
    rest_first(s, d, uid, work.id, now)
    ensure_queued(s, d, work.id, now)
    set_activity(s, work.id, "scraping", unpause=True, now=now)
    s.acquire.request(work.id, remaining=None, start_url=url, requested_by=uid, now=now)
