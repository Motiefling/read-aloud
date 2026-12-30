"""Identifiers and content hashes.

- Random ids (works, notes, rules, jobs created at runtime): ``new_id()``, a UUID4 string,
  the same shape the old app used, so old and new ids sit side by side.
- Stable ids (rows the migration derives from old data): ``stable_id(*parts)``, a UUID5 of
  the parts, so running the migration twice gives identical ids.
- Block ids: ``s0012.b0037`` = section ordinal 12, block 37, stable from source through
  translation to audio alignment.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from typing import Any

_NAMESPACE = uuid.UUID("6f1d3a52-6c0e-4a4b-9a43-3f0b2d5e7c11")  # fixed: never change
_BLOCK_ID = re.compile(r"^s(\d{4,})\.b(\d{4,})$")


def new_id() -> str:
    return str(uuid.uuid4())


def stable_id(*parts: Any) -> str:
    return str(uuid.uuid5(_NAMESPACE, "\x1f".join(str(p) for p in parts)))


def block_id(section_ordinal: int, block_index: int) -> str:
    if section_ordinal < 0 or block_index < 0:
        raise ValueError("ordinals and block indexes are non-negative")
    return f"s{section_ordinal:04d}.b{block_index:04d}"


def parse_block_id(value: str) -> tuple[int, int]:
    m = _BLOCK_ID.match(value)
    if not m:
        raise ValueError(f"not a block id: {value!r}")
    return int(m.group(1)), int(m.group(2))


def canonical_json(value: Any) -> str:
    """JSON with sorted keys and no whitespace: the input to every content hash."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def content_hash(value: Any) -> str:
    """``sha256:<hex>`` of a string, bytes, or JSON-able value."""
    if isinstance(value, bytes):
        data = value
    elif isinstance(value, str):
        data = value.encode("utf-8")
    else:
        data = canonical_json(value).encode("utf-8")
    return "sha256:" + hashlib.sha256(data).hexdigest()


LEGACY_PREFIX = "legacy:"


def legacy_hash(old_hash: str | None) -> str:
    """Wrap a hash the old app stored, so it is never mistaken for a new-style hash."""
    return LEGACY_PREFIX + (old_hash if old_hash else "none")


def unwrap_legacy_hash(value: str | None) -> str | None:
    """The old app's stored hash back out of ``legacy:<hash>``; ``None`` for ``legacy:none``."""
    if not value or not value.startswith(LEGACY_PREFIX):
        return None
    inner = value[len(LEGACY_PREFIX):]
    return None if inner == "none" else inner
