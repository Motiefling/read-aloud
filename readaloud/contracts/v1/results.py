"""Worker reports results or failures; server acknowledges."""

from __future__ import annotations

from typing import Annotated, Any, Literal, Union

from pydantic import Field, TypeAdapter

from ...base.vocab import FailureKind
from .common import Message, Part
from .leases import Block


class CallStats(Part):
    count: int = 0
    retries: int = 0
    tokens: int = 0
    seconds: float = 0.0


class EngineInfo(Part):
    id: str
    version: str = ""


class TermGuess(Part):
    """A word the model wanted to leave in Chinese and had to guess in English."""
    source: str
    times: int = Field(1, ge=1)
    context: str = ""               # the Chinese around it
    english: str = ""               # what the model wrote there
    original: str = ""              # ``source`` in the site's characters, if those are others (traditional)


class TranslateResult(Message):
    type: Literal["translate_result"] = "translate_result"
    lease_id: str
    blocks: list[Block]
    calls: CallStats = CallStats()
    engine: EngineInfo
    warnings: list[str] = []
    guesses: list[TermGuess] = []


class TitlesResult(Message):
    type: Literal["titles_result"] = "titles_result"
    lease_id: str
    titles: list[Block]             # those it has no good English for are left out
    engine: EngineInfo


class AlignmentSpan(Part):
    block_id: str
    start_s: float
    end_s: float


class RenderResult(Message):
    type: Literal["render_result"] = "render_result"
    lease_id: str
    audio_key: str
    duration_s: float
    bytes: int
    alignment: list[AlignmentSpan] = []


class StageFailure(Message):
    type: Literal["failure"] = "failure"
    lease_id: str
    kind: FailureKind
    message: str
    detail: dict[str, Any] = {}


StageResult = Annotated[Union[TranslateResult, TitlesResult, RenderResult, StageFailure], Field(discriminator="type")]
_STAGE_RESULT = TypeAdapter(StageResult)


def parse_stage_result(payload: dict[str, Any]) -> TranslateResult | TitlesResult | RenderResult | StageFailure:
    return _STAGE_RESULT.validate_python(payload)


class Ack(Message):
    accepted: bool
    reason: str | None = None       # e.g. 'lease expired', 'superseded'
    next_poll_s: int = 0
