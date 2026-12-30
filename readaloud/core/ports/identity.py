"""Identity: who is making a request. The core only ever sees a user id (a string).

Tailscale is the first adapter; real accounts may come later as another one.
"""

from __future__ import annotations

from typing import Mapping, Protocol


class LoginRequired(Exception):
    """The request carries no identity and this deployment refuses anonymous callers
    (decision D: production refuses; only a dev config falls back to a ``local`` user)."""


class Identity(Protocol):
    def user_for(self, headers: Mapping[str, str]) -> str:
        """The caller's user id. Raises ``LoginRequired`` when there is none and anonymous
        callers are not allowed."""
        ...

    def has_login(self, headers: Mapping[str, str]) -> bool: ...
