"""Canonical identity of a work's source URL, the dedup key in ``work_sources``.

Generic rule until per-site adapters (step 10) supply their own: https, lowercase host
without ``www.``, no query or fragment, no trailing slash. ``source`` is the host.
So ``https://www.funs.me/book/1978.html?from=x`` and ``http://funs.me/book/1978.html``
are the same work.
"""

from __future__ import annotations

from urllib.parse import urlsplit


def source_of(url: str) -> str:
    host = (urlsplit(url.strip()).hostname or "").lower()
    return host[4:] if host.startswith("www.") else host


def canonical_url(url: str) -> str:
    parts = urlsplit(url.strip())
    path = parts.path.rstrip("/") or "/"
    return f"https://{source_of(url)}{path}"
