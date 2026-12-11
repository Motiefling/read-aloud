"""Normalize: raw chapter text -> numbered source blocks (``s<ordinal>.b<n>``), one per
non-empty line, each line kept exactly (the same rule as the legacy reader, so old and new
chapters split the same way)."""

from __future__ import annotations

from ...base.ids import block_id
from ...base.models import Block

VERSION = "normalize/1"


def blocks_from_text(text: str, ordinal: int) -> tuple[Block, ...]:
    lines = [line for line in text.splitlines() if line.strip()]
    return tuple(Block(block_id(ordinal, i), line) for i, line in enumerate(lines, 1))
