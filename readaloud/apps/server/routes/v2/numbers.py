"""/api/v2: chapters by the numbers people see (DESIGN_LOG D55)."""

from __future__ import annotations

from fastapi import APIRouter, Query, Request

from .schemas import ChapterNameOut, PlaceOut
from .works import deps, user, visible_work

router = APIRouter()


@router.get("/works/{work_id}/place", response_model=PlaceOut, summary="Where the chapter with a shown number is in the list")
def get_place(work_id: str, http: Request, number: int = Query(ge=0), skipped: bool = Query(True, description="as in /sections")):
    with deps(http).store.reading() as s:
        visible_work(s, work_id, user(http))
        return {"offset": s.works.place_of(work_id, number, with_skipped=skipped, user_id=user(http))}


@router.get("/works/{work_id}/names", response_model=list[ChapterNameOut], summary="What to call some chapters",
            description="For notes, which know a chapter by its stored number. Chapters that are gone are left out.")
def get_names(work_id: str, http: Request, number: list[int] = Query(default=[], max_length=500)):
    with deps(http).store.reading() as s:
        visible_work(s, work_id, user(http))
        numbering = s.works.numbering([work_id])[work_id]
        found = [x for n in dict.fromkeys(number) if (x := s.works.section_by_number(work_id, n)) is not None]
        return [{"number": x.number, **numbering.out(x.number), "ordinal": x.ordinal, "title": x.title, "title_translated": x.title_translated}
                for x in found]
