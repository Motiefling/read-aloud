"""Canonical identity of a work's source URL, the dedup key in ``work_sources``.

Rule: https, lowercase host without ``www.``, no query or fragment, no trailing slash, and a
site's alias domain replaced by its canonical one (D16). ``source`` is that canonical host.
So ``https://www.funs.me/book/1978.html?from=x``, ``http://funs.me/book/1978.html`` and, with
``fun8.us`` configured as an alias of ``funs.me``, ``https://fun8.us/book/1978.html`` are the
same work.

``aliases`` maps alias host -> canonical host. It comes from config (the scraper's site
``aliases``, ``ScraperSettings.alias_map()``), so there is no per-domain code here: if a site's
alias turns out not to share its book ids, removing it from config undoes the merge rule.
"""

from __future__ import annotations

from typing import Mapping
from urllib.parse import urlsplit

from ...base.ids import content_hash

_OWN = "#private-"


def source_of(url: str, aliases: Mapping[str, str] | None = None) -> str:
    host = (urlsplit(url.strip()).hostname or "").lower()
    host = host[4:] if host.startswith("www.") else host
    return (aliases or {}).get(host, host)


def canonical_url(url: str, aliases: Mapping[str, str] | None = None) -> str:
    parts = urlsplit(url.strip())
    path = parts.path.rstrip("/") or "/"
    return f"https://{source_of(url, aliases)}{path}"


def names_for(url: str, user_id: str, aliases: Mapping[str, str] | None = None) -> tuple[str, str]:
    """What a book can be known by, like an upload's ``identities``: its address, and a name for when that one is taken by
    somebody's private book. This user then gets a book of their own, and nothing tells them that the other exists."""
    address = canonical_url(url, aliases)
    return address, f"{address}{_OWN}{content_hash([address, user_id])}"


def without_owner(identity: str) -> str:
    return identity.split(_OWN)[0]


def bookmark_url(url: str, aliases: Mapping[str, str] | None = None) -> str:
    """The same for a site nobody has written an adapter for. Any part of the address can be what names the book there
    (``novel.php?id=12``, ``#/book/12``), so the query stays, and so does a fragment that is a path."""
    parts = urlsplit(url.strip())
    return (canonical_url(url, aliases) + (f"?{parts.query}" if parts.query else "")
            + (f"#{parts.fragment}" if parts.fragment.startswith(("/", "!")) else ""))


def is_alias(url: str, aliases: Mapping[str, str] | None) -> bool:
    """The URL's host is an alias domain (its identity uses another host)."""
    return source_of(url) != source_of(url, aliases)
