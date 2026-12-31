"""Private works on the old API: whoever didn't add one gets the answer for a work that doesn't exist (D12)."""

from __future__ import annotations

from fastapi import HTTPException, Request

from .....core.catalog import can_see
from .common import deps, user_id


def only_visible(http: Request) -> None:
    """On every route: refuses the work it names (or the work of the job, note or rule it names)."""
    ids = http.path_params
    if not ids:
        return
    d = deps(http)
    with d.store.reading() as s:
        work_id, missing = ids.get("novel_id"), "Novel not found"
        if "job_id" in ids:
            work_id, missing = (s.compat.job(ids["job_id"]) or {}).get("novel_id"), "Job not found"
        elif "note_id" in ids:
            note = s.library.note(ids["note_id"])
            work_id, missing = note.work_id if note else None, "Note not found"
        elif "rule_id" in ids:
            from .replacements import KINDS
            rule = s.rules.rule(KINDS[ids["kind"]], ids["rule_id"]) if ids["kind"] in KINDS else None
            work_id, missing = rule.work_id if rule else None, "Replacement not found"
        work = s.works.get_work(work_id) if work_id else None
        if work is not None and not can_see(work, user_id(http)):
            raise HTTPException(404, missing)


def hidden_works(s, uid: str) -> set[str]:
    return {w.id for w in s.works.list_works() if not can_see(w, uid)}
