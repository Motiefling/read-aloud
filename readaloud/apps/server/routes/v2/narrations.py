"""/api/v2 narrations of a work: one per voice, shared by everybody who can see the work."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request, Response

from ...narrations import ask_for, choose, overview
from .schemas import NarrationIn, NarrationsOut
from .works import deps, user, visible_work

router = APIRouter()


def _known(s, work_id: str, key: str) -> None:
    if key not in s.works.narrations(work_id) and key not in s.queue.narrations_waiting(work_id) \
            and key not in s.library.narrations_heard(work_id):
        raise HTTPException(404, "this work has no such narration")


@router.get("/works/{work_id}/narrations", response_model=NarrationsOut, summary="The voices this work is narrated in, and yours")
def list_narrations(work_id: str, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        return overview(s, d, uid, visible_work(s, work_id, uid), d.now())


@router.post("/works/{work_id}/narrations", response_model=NarrationsOut, summary="Narrate what a version is missing",
             description="Without an id: a version in the caller's own voice. This is GPU work for every chapter. It changes "
                         "nothing about who hears what.")
def ask(work_id: str, body: NarrationIn, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        work = visible_work(s, work_id, uid)
        if body.id:
            _known(s, work_id, body.id)
        queued = ask_for(s, d, uid, work, body.id, d.now())
        out = overview(s, d, uid, work, d.now())
    if queued:
        d.wake()
    return out


@router.put("/library/{work_id}/narration", response_model=NarrationsOut, summary="Choose which version you hear",
            description="Puts the work on your shelf. Your place moves to the same sentence of the other version.")
def choose_narration(work_id: str, body: NarrationIn, http: Request):
    d, uid = deps(http), user(http)
    if not body.id:
        raise HTTPException(400, "which one?")
    with d.store.reading() as s:
        work = visible_work(s, work_id, uid)
        _known(s, work_id, body.id)
    choose(d, uid, work, body.id)
    with d.store.session() as s:
        return overview(s, d, uid, work, d.now())


@router.delete("/works/{work_id}/narrations/{key}", status_code=204, summary="Stop narrating a version",
               description="Cancels its waiting chapters; finished ones stay. Refused while somebody hears it.")
def stop(work_id: str, key: str, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        visible_work(s, work_id, uid)
        heard = s.library.narrations_heard(work_id)
        if key in heard or None in heard:
            raise HTTPException(409, "someone is listening to this version")
        s.queue.cancel_narration(work_id, key, d.now())
    return Response(status_code=204)
