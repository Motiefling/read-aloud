"""Identity from Tailscale: the ``Tailscale-User-Login`` header, trimmed and lowercased,
or ``local`` when it is missing (exactly as the old app). Trusted as-is: the server is only
reachable through Tailscale (CLAUDE.md invariant)."""

from __future__ import annotations

from typing import Mapping

HEADER = "Tailscale-User-Login"
DEFAULT_USER_ID = "local"


class TailscaleIdentity:
    def user_for(self, headers: Mapping[str, str]) -> str:
        login = (headers.get(HEADER) or headers.get(HEADER.lower()) or "").strip().lower()
        return login or DEFAULT_USER_ID
