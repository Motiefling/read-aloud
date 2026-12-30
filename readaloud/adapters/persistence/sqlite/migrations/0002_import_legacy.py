"""0002: import the old app's data from the ``legacy_*`` tables (proposal section 6).

A no-op on a fresh database. Options (from the migrate CLI): ``voice`` / ``speed`` /
``tts_engine`` (the preset of migrated renders, decision 8), ``legacy_novels`` (folder of
``<novel_id>/`` dirs to check MP3s against by listing), ``merge_into_owner`` (default
``['', 'local']``, decision 7), ``source_lang`` (default ``zh``).
"""

from __future__ import annotations

from ..legacy_import import run


def apply(ctx) -> None:
    run(ctx)
