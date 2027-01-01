"""/api/v2 a work's words that the model had to guess: candidates for the glossary. The pinned terms themselves are word fixes
(the replacement rules of the older API)."""

from __future__ import annotations

from dataclasses import asdict

from fastapi import APIRouter, Request

from .....base.vocab import Stage
from .....core.glossary import is_pinned, split_rules
from .schemas import GuessesOut, GuessIn
from .works import deps, user, visible_work

router = APIRouter()
SHOWN = 50


def _guesses(s, work_id: str) -> dict:
    pinned, _ = split_rules((r.find_text, r.replace_text) for r in s.rules.rules_for(Stage.TRANSLATE, work_id))
    left = [g for g in s.rules.guesses(work_id) if not is_pinned((g.source, g.original), pinned)]
    return {"work_id": work_id, "total": len(left), "guesses": [asdict(g) for g in left[:SHOWN]]}


@router.get("/works/{work_id}/guesses", response_model=GuessesOut, summary="Words the model wanted to leave in Chinese and had to guess",
            description="The most frequent first, without those that have a pinned translation by now and those that were hidden.")
def get_guesses(work_id: str, http: Request):
    with deps(http).store.reading() as s:
        visible_work(s, work_id, user(http))
        return _guesses(s, work_id)


@router.patch("/works/{work_id}/guesses", response_model=GuessesOut, summary="Hide a word from the list, or show it again",
              description="For everybody who can see the work, like the pinned translations.")
def hide_guess(work_id: str, body: GuessIn, http: Request):
    d, uid = deps(http), user(http)
    with d.store.session() as s:
        visible_work(s, work_id, uid)
        if body.hidden:
            s.rules.hide_guess(work_id, body.source, uid, d.now())
        else:
            s.rules.show_guess(work_id, body.source)
        return _guesses(s, work_id)
