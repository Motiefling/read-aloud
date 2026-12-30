"""How the worker proves itself to ``/internal`` (D13): a shared secret token, sent on every
request as ``Authorization: Bearer <token>``. Not a message, so it doesn't change v1's messages;
the server and every caller (the worker, the gaming command) use these helpers."""

from __future__ import annotations

import hmac

HEADER = "Authorization"
SCHEME = "Bearer "


def auth_headers(token: str | None) -> dict[str, str]:
    """The header to send; none when no token is configured (a dev setup)."""
    return {HEADER: SCHEME + token} if token else {}


def token_matches(header_value: str | None, expected: str) -> bool:
    """Constant-time check of an ``Authorization`` value against the configured token."""
    if not header_value or not header_value.startswith(SCHEME):
        return False
    return hmac.compare_digest(header_value[len(SCHEME):].encode("utf-8"), expected.encode("utf-8"))
