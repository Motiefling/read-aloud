"""Which book a link means for this person (DESIGN_LOG D51): never somebody else's private one."""

from __future__ import annotations

from ...base.models import Work, WorkSource
from ...core.catalog import can_see
from ...core.sources.identity import names_for, source_of
from .deps import ServerDeps


def book_at(s, d: ServerDeps, uid: str, address: str) -> Work | None:
    """Their own before one in the catalog, if there are both."""
    site = source_of(address, d.site_aliases)
    found = [w for name in names_for(address, uid, d.site_aliases) if (w := s.works.find_by_source(site, name)) and can_see(w, uid)]
    return next((w for w in found if w.added_by == uid), found[0] if found else None)


def give_address(s, d: ServerDeps, uid: str, work_id: str, address: str) -> None:
    """Only when ``book_at`` found none."""
    site, (name, own) = source_of(address, d.site_aliases), names_for(address, uid, d.site_aliases)
    s.works.add_source(WorkSource(work_id, site, own if s.works.find_by_source(site, name) else name, address))
