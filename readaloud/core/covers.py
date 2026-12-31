"""What counts as a cover picture. The bytes come from a website, so they are checked, not trusted."""

from __future__ import annotations

MAX_BYTES = 5_000_000


def picture_type(data: bytes) -> str | None:
    """"jpg", "png", "webp" or "gif", from the first bytes; None for anything else (an error page, SVG)."""
    if data.startswith(b"\xff\xd8\xff"):
        return "jpg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return "gif"
    return None
