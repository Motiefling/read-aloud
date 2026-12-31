"""Downloading a picture whose address a site's page gave. The page isn't ours, so the address is
checked before every request, redirects included: only http(s), and only to public addresses, never to
this server, the home network or the tailnet. Stops as soon as the file is larger than allowed."""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from urllib.parse import urljoin, urlparse

from ...core.ports.source import SourceError

MAX_REDIRECTS = 5
TOTAL_TIMEOUT_S = 60


async def check_public(url: str) -> None:
    u = urlparse(url)
    if u.scheme not in ("http", "https") or not u.hostname:
        raise SourceError(f"not a web address: {url}")
    found = await asyncio.get_running_loop().getaddrinfo(u.hostname, u.port or 443, type=socket.SOCK_STREAM)
    for *_, address in found:
        ip = ipaddress.ip_address(address[0].split("%")[0])
        ip = getattr(ip, "ipv4_mapped", None) or ip
        if not ip.is_global or ip.is_multicast:
            raise SourceError(f"{u.hostname} is not a public address")


async def download(client, url: str, max_bytes: int, *, cookies: dict[str, str] | None = None) -> bytes:
    """``client`` is an ``httpx.AsyncClient``. ``cookies`` go with the first request only, not to where it redirects."""
    headers = {"Cookie": "; ".join(f"{k}={v}" for k, v in cookies.items())} if cookies else None
    async with asyncio.timeout(TOTAL_TIMEOUT_S):
        for _ in range(MAX_REDIRECTS + 1):
            await check_public(url)
            async with client.stream("GET", url, headers=headers, follow_redirects=False) as r:
                if r.has_redirect_location:
                    url, headers = urljoin(url, r.headers["location"]), None
                    continue
                r.raise_for_status()
                data = bytearray()
                async for part in r.aiter_bytes():
                    data += part
                    if len(data) > max_bytes:
                        raise SourceError(f"{url} is larger than {max_bytes} bytes")
                return bytes(data)
    raise SourceError(f"too many redirects from {url}")
