"""/api/v2: stop points, where translation stops because an author's note follows (DESIGN_LOG D50). Shared by everybody, like
find/replace rules."""

from __future__ import annotations

from dataclasses import replace

from fastapi import APIRouter, HTTPException, Request, Response

from .....base.ids import new_id
from .....base.models import StopPoint
from .....core.stages.stop_points import MIN_CHARS, plain
from .schemas import StopPointIn, StopPointOut, StopPointPatch
from .works import deps, user, visible_work

router = APIRouter()


def _out(p: StopPoint) -> dict:
    return {"id": p.id, "work_id": p.work_id, "text": p.text}


def _text(text: str) -> str:
    text = text.strip()
    if len(plain(text)) < MIN_CHARS:
        raise HTTPException(400, f"a stop point needs at least {MIN_CHARS} characters")
    return text


@router.get("/stop-points", response_model=list[StopPointOut], summary="Where translation stops",
            description="With `work_id`: those of that work, then those for every work. Without: only the latter.")
def list_stop_points(http: Request, work_id: str | None = None):
    with deps(http).store.reading() as s:
        if work_id is not None:
            visible_work(s, work_id, user(http))
        return [_out(p) for p in s.rules.stop_points(work_id)]


@router.post("/stop-points", response_model=StopPointOut, summary="Add one",
             description="A paragraph that starts with `text` ends what is translated of a chapter, if it is in its last part "
                         "(`translate_stage.stop_points_after`). For chapters translated from now on.")
def add_stop_point(body: StopPointIn, http: Request):
    d, uid, now = deps(http), user(http), deps(http).now()
    with d.store.session() as s:
        if body.work_id is not None:
            visible_work(s, body.work_id, uid)
        s.library.ensure_user(uid, now)
        point = StopPoint(new_id(), _text(body.text), now, now, work_id=body.work_id, created_by=uid)
        s.rules.save_stop_point(point)
    return _out(point)


def _one(s, point_id: str, uid: str) -> StopPoint:
    point = s.rules.stop_point(point_id)
    if point is None:
        raise HTTPException(404, "stop point not found")
    if point.work_id is not None:
        visible_work(s, point.work_id, uid)
    return point


@router.patch("/stop-points/{point_id}", response_model=StopPointOut, summary="Change its text, or use it in every work")
def change_stop_point(point_id: str, body: StopPointPatch, http: Request):
    d = deps(http)
    with d.store.session() as s:
        point = _one(s, point_id, user(http))
        if body.text is not None:
            point = replace(point, text=_text(body.text))
        if body.every_work:
            point = replace(point, work_id=None)
        s.rules.save_stop_point(replace(point, updated_at=d.now()))
    return _out(point)


@router.delete("/stop-points/{point_id}", status_code=204, summary="Delete one")
def delete_stop_point(point_id: str, http: Request):
    with deps(http).store.session() as s:
        s.rules.delete_stop_point(_one(s, point_id, user(http)).id)
    return Response(status_code=204)
