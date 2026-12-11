"""Import the old app's data (``legacy_*`` tables) into the new schema.

read.py   loads the old tables          plan.py   decides merges, mappings, orphans (no writes)
write.py  inserts the new rows          checks.py invariants (abort on failure) + edge-case counts

Called by migration 0002. Deterministic: ids of derived rows are UUID5s of their inputs and
every timestamp comes from old data or the migration's ``now``.
"""

from __future__ import annotations

from .checks import edge_cases, run_invariants
from .plan import build_plan
from .read import read_legacy
from .write import write_plan


def run(ctx) -> None:
    old = read_legacy(ctx.con)
    if old is None:
        ctx.report["import"] = {"skipped": "no legacy tables (fresh database)"}
        return
    plan = build_plan(old, ctx.options, ctx.now)
    before = old.counts()
    write_plan(ctx.con, plan, ctx.now)
    after = {t: ctx.con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in AFTER_TABLES}
    report = {
        "counts_before": before,
        "counts_after": after,
        **plan.report,
        "edge_cases": edge_cases(old, plan),
    }
    report["invariants"] = run_invariants(ctx.con, old, plan, ctx.options)
    report["novel_status_now_derived"] = plan.report.get("novel_status_now_derived", {})
    ctx.report["import"] = report
    failed = [name for name, r in report["invariants"].items() if not r["ok"]]
    if failed:
        raise RuntimeError(f"import invariants failed: {failed}")


AFTER_TABLES = (
    "works", "work_sources", "sections", "stage_records", "voice_presets", "renders",
    "replacement_rules", "users", "library_entries", "entry_tags", "listened_sections", "progress",
    "notes", "user_settings", "queue_order", "jobs", "compat_work_state", "compat_jobs", "compat_settings",
)
