"""Identity from Tailscale: the ``Tailscale-User-Login`` header, trimmed and lowercased.
Trusted as-is: the server is only reachable through Tailscale (CLAUDE.md invariant).

Without the header: ``require_login=True`` (production, decision D) raises
``LoginRequired``; ``require_login=False`` (dev config only) falls back to ``local``, as
the old app always did.
"""

from __future__ import annotations

from typing import Mapping

from ...core.ports.identity import LoginRequired

HEADER = "Tailscale-User-Login"
DEFAULT_USER_ID = "local"


class TailscaleIdentity:
    def __init__(self, *, require_login: bool = False, dev_user: str = DEFAULT_USER_ID) -> None:
        self.require_login = require_login
        self.dev_user = dev_user

    @staticmethod
    def _login(headers: Mapping[str, str]) -> str:
        return (headers.get(HEADER) or headers.get(HEADER.lower()) or "").strip().lower()

    def has_login(self, headers: Mapping[str, str]) -> bool:
        return bool(self._login(headers))

    def user_for(self, headers: Mapping[str, str]) -> str:
        login = self._login(headers)
        if login:
            return login
        if self.require_login:
            raise LoginRequired(f"no {HEADER} header")
        return self.dev_user
