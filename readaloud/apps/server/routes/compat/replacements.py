"""/api/.../replacements: find/replace rules, on the repository. ``pre`` = translate-stage
rules, ``post`` = speech_prep-stage rules."""

from __future__ import annotations

from dataclasses import replace

from fastapi import APIRouter, HTTPException, Request

from .....base.ids import new_id
from .....base.models import ReplacementRule
from .....base.vocab import Stage
from .common import deps, user_id
from .schemas import ReplacementCreate, ReplacementResponse, ReplacementUpdate

router = APIRouter()
KINDS = {"pre": Stage.TRANSLATE, "post": Stage.SPEECH_PREP}


def stage_or_404(kind: str) -> Stage:
    if kind not in KINDS:
        raise HTTPException(404, f"Unknown replacement kind '{kind}'")
    return KINDS[kind]


def _response(r: ReplacementRule) -> ReplacementResponse:
    return ReplacementResponse(id=r.id, novel_id=r.work_id, is_global=r.work_id is None, find_text=r.find_text,
                               replace_text=r.replace_text or "")


@router.get("/novels/{novel_id}/replacements/{kind}", response_model=list[ReplacementResponse])
def list_replacements(novel_id: str, kind: str, http: Request):
    stage = stage_or_404(kind)
    with deps(http).store.session() as s:
        return [_response(r) for r in s.rules.rules_for(stage, novel_id)]


@router.post("/novels/{novel_id}/replacements/{kind}", response_model=ReplacementResponse)
def create_replacement(novel_id: str, kind: str, body: ReplacementCreate, http: Request):
    """Create a rule scoped to this novel or global. A rule for a novel that doesn't exist is
    refused (phase 0 bug 12, fixed). ``created_by`` records who made it (decision 4)."""
    stage = stage_or_404(kind)
    d = deps(http)
    now = d.now()
    with d.store.session() as s:
        scope = None if body.is_global else novel_id
        if scope is not None and s.works.get_work(scope) is None:
            raise HTTPException(404, "Novel not found")
        rule = ReplacementRule(id=new_id(), stage=stage, work_id=scope, find_text=body.find_text,
                               replace_text=body.replace_text or "", created_by=user_id(http),
                               created_at=now, updated_at=now)
        s.rules.save_rule(rule)
    return _response(rule)


@router.patch("/replacements/{kind}/{rule_id}", response_model=ReplacementResponse)
def update_replacement(kind: str, rule_id: str, body: ReplacementUpdate, http: Request):
    stage = stage_or_404(kind)
    d = deps(http)
    with d.store.session() as s:
        rule = s.rules.rule(stage, rule_id)
        if rule is None:
            raise HTTPException(404, "Replacement not found")
        changes: dict = {}
        if body.find_text is not None:
            changes["find_text"] = body.find_text
        if body.replace_text is not None:
            changes["replace_text"] = body.replace_text
        if body.is_global is not None:
            if body.is_global:
                changes["work_id"] = None
            elif rule.work_id is None:
                raise HTTPException(400, "Cannot demote a global rule without a target novel; "
                                         "delete and recreate it scoped to the novel instead.")
        if not changes:
            return _response(rule)
        rule = replace(rule, **changes, updated_at=d.now())
        s.rules.save_rule(rule)
    return _response(rule)


@router.delete("/replacements/{kind}/{rule_id}")
def delete_replacement(kind: str, rule_id: str, http: Request):
    stage = stage_or_404(kind)
    with deps(http).store.session() as s:
        if not s.rules.delete_rule(stage, rule_id):
            raise HTTPException(404, "Replacement not found")
    return {"status": "deleted"}
