"""Alan's numbered chunks (origin/waterlock 97769de), on block ids.

A block longer than ``max_chars`` is split into pieces on Chinese sentence ends (then any
Chinese punctuation, then a hard cut). Pieces are packed into batches of at most ``max_chars``
characters; each batch is sent as ``[1] ...\\n[2] ...`` and answered by number, so the
mapping from piece to translation is exact by construction.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

SENTENCE_END = re.compile(r"(?<=[。！？；…」』])")
ANY_PUNCT = re.compile(r"(?<=[，、：；。！？…」』）])")
NUMBER_MARKER = re.compile(r"^[ \t]*[\[【][ \t]*(\d+)[ \t]*[\]】][ \t]*", re.MULTILINE)


@dataclass(frozen=True)
class Piece:
    block_id: str
    index: int          # piece number within its block
    text: str


def split_block(text: str, max_chars: int) -> list[str]:
    if len(text) <= max_chars:
        return [text]
    for pattern in (SENTENCE_END, ANY_PUNCT):
        parts = [p for p in pattern.split(text) if p.strip()]
        if len(parts) > 1:
            out, cur = [], ""
            for p in parts:
                if cur and len(cur) + len(p) > max_chars:
                    out.append(cur)
                    cur = p
                else:
                    cur += p
            if cur:
                out.append(cur)
            if all(len(x) <= max_chars for x in out):
                return out
            return [y for x in out for y in split_block(x, max_chars)] if len(out) > 1 else \
                [text[i:i + max_chars] for i in range(0, len(text), max_chars)]
    return [text[i:i + max_chars] for i in range(0, len(text), max_chars)]


def pieces_of(blocks: list[tuple[str, str]], max_chars: int) -> list[Piece]:
    return [Piece(bid, i, p) for bid, text in blocks for i, p in enumerate(split_block(text, max_chars))]


def batch_pieces(pieces: list[Piece], max_chars: int) -> list[list[Piece]]:
    batches: list[list[Piece]] = []
    size = 0
    for p in pieces:
        if not batches or size + len(p.text) > max_chars:
            batches.append([])
            size = 0
        batches[-1].append(p)
        size += len(p.text)
    return batches


def number(texts: list[str]) -> str:
    return "\n".join(f"[{n}] {t}" for n, t in enumerate(texts, 1))


def parse_numbered(output: str, count: int) -> tuple[dict[int, str], list[int]]:
    """(number -> text, out-of-range or repeated numbers). First occurrence of a number wins."""
    parts = NUMBER_MARKER.split(output)
    found: dict[int, str] = {}
    stray: list[int] = []
    for num, body in zip(parts[1::2], parts[2::2]):
        n = int(num)
        body = " ".join(line.strip() for line in body.splitlines() if line.strip())
        if not 1 <= n <= count or n in found:
            stray.append(n)
            continue
        if body:
            found[n] = body
    return found, stray


def strip_markers(text: str) -> str:
    return NUMBER_MARKER.sub("", text).strip()
