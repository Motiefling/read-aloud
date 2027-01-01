"""Which adapter serves a URL. Sites come from config (``scraper.sites``); a configured site
without its own module goes to ``fallback`` (the server passes the old-scraper wrapper,
``apps/server/legacy_source.py``), else it is unsupported."""

from __future__ import annotations

from urllib.parse import urlparse

from ...base.config import ScraperSettings
from ...base.vocab import WorkKind
from ...core.ports.source import BookLink
from .base import SiteSource
from .sites.ao3 import Ao3
from .sites.dxmwx import Dxmwx
from .sites.funs_me import FunsMe
from .sites.ixdzs8 import Ixdzs8
from .sites.piaotia import Piaotia
from .sites.ttkan import Ttkan

SITES: dict[str, type[SiteSource]] = {c.id: c for c in (FunsMe, Dxmwx, Ttkan, Piaotia, Ixdzs8, Ao3)}

# Adapters not yet checked against a real recorded page: the old scraper keeps serving these
# when the caller gives a fallback. dxmwx.org answered HTTP 520 (Cloudflare: origin down) when
# the fixtures were recorded on 2026-12-11; its module is checked on synthetic pages only.
UNVERIFIED = {"dxmwx.org"}


class UnsupportedSite(Exception):
    pass


def site_key(url: str, scraper: ScraperSettings) -> str:
    host = urlparse(url).netloc.lower().removeprefix("www.")
    for key, prof in scraper.sites.items():
        if host == key or host in prof.aliases:
            return key
    raise UnsupportedSite(f"no site profile for {host}")


def book_link(url: str, scraper: ScraperSettings) -> BookLink:
    """Raises ``SourceRefused`` for a link its site says is no book. A site nobody knows says nothing."""
    try:
        cls = SITES.get(site_key(url, scraper))
    except UnsupportedSite:
        cls = None
    return cls.book_link(url) if cls else BookLink(url)


def kind_of(site: str) -> WorkKind:
    """What a configured site has."""
    return SITES[site].kind if site in SITES else WorkKind.WEB_SERIAL


def source_for(url: str, scraper: ScraperSettings, fetcher=None, fallback=None):
    key = site_key(url, scraper)
    cls = SITES.get(key)
    if key in UNVERIFIED and fallback is not None:
        return fallback(key, scraper.sites[key])
    if cls is None:
        if fallback is None:
            raise UnsupportedSite(f"{key} has a profile but no adapter")
        return fallback(key, scraper.sites[key])
    return cls(scraper.sites[key], scraper, fetcher=fetcher)
