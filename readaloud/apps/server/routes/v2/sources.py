"""/api/v2 sources (read only): the sites a book can be added from, as configured (``scraper.sites``)."""

from __future__ import annotations

from fastapi import APIRouter, Request

from .schemas import SiteOut
from .works import deps, user

router = APIRouter()


@router.get("/sources", response_model=list[SiteOut], summary="The sites books can be added from")
def get_sources(http: Request):
    user(http)
    d = deps(http)
    return [{"site": site, "aliases": sorted(a for a, s in d.site_aliases.items() if s == site)} for site in d.sites]
