"""0004: re-attach chapter source files that lost their row in the old app (bug 17).

Runs after the import. Needs the folder of ``<novel_id>/`` dirs: option ``orphan_source_dir``,
else ``legacy_novels`` (the folder 0002 checks MP3s against). Without it the migration fails rather than being recorded
as applied without looking, unless ``skip_orphan_recovery`` is set; a database that never
had old data skips it. Details: ``legacy_import/recover.py``. Report key: ``recovered``.
"""

from __future__ import annotations

from pathlib import Path

from ..legacy_import.recover import recover_orphan_sources


def apply(ctx) -> None:
    has_legacy = ctx.con.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'legacy_novels'").fetchone()
    if not has_legacy:
        ctx.report["recovered"] = {"skipped": "no legacy tables (fresh database)"}
        return
    if ctx.options.get("skip_orphan_recovery"):
        ctx.report["recovered"] = {"skipped": "skip_orphan_recovery option set"}
        return
    root = ctx.options.get("orphan_source_dir") or ctx.options.get("legacy_novels")
    if not root or not Path(root).is_dir():
        # refuse rather than mark 0004 applied without looking: it would never run again
        raise RuntimeError("0004 needs the old novels folder (--legacy-novels <data_dir>/novels) to recover "
                           "chapter files without rows; pass skip_orphan_recovery to skip on purpose")
    ctx.report["recovered"] = recover_orphan_sources(ctx.con, Path(root), ctx.now)
