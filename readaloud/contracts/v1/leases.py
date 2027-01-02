"""Worker asks for work; server hands out leases."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal, Union

from pydantic import BeforeValidator, Field

from .common import Message, Part
from .voice import VoicePresetV1


class WorkerCapabilities(Part):
    engine_id: str | None = None          # translation engine adapter, e.g. 'vllm'
    supports_batching: bool = False
    supports_token_block: bool = False
    supports_glossary: bool = False       # understands ``glossary``; for others the server puts the terms into the text
    supports_titles: bool = False         # understands TitlesInput; the server sends none otherwise
    tts_engine: str | None = None
    voices: list[str] = []
    voice_features: list[str] = []        # what it can do for a voice (``VoicePreset.needs``); none for older workers


class LeaseRequest(Message):
    worker_id: str
    pool: Literal["translate", "render"]
    limit: int = Field(1, ge=1, le=64)
    wait_s: int = Field(0, ge=0, le=30)   # long-poll: hold up to this long when idle
    capabilities: WorkerCapabilities = WorkerCapabilities()


class Block(Part):
    id: str        # 's0012.b0037'
    text: str


class PinnedTerm(Part):
    """A name or term with one fixed translation. ``source`` may be in traditional or simplified characters."""
    source: str
    target: str


class TranslateInput(Part):
    type: Literal["translate"] = "translate"
    source_lang: str
    target_lang: str
    blocks: list[Block]
    pre_rules_applied: bool = True
    # The book's own before those for every book. Servers from before the glossary send null.
    glossary: Annotated[list[PinnedTerm], BeforeValidator(lambda v: [] if v is None else v)] = []


class SentenceRef(Part):
    block_id: str
    index: int
    text: str


class RenderInput(Part):
    type: Literal["render"] = "render"
    sentences: list[SentenceRef]
    preset: VoicePresetV1
    render_key: str


class TitlesInput(Part):
    """Titles of chapters and books. It may come on top of ``LeaseRequest.limit``, and isn't tied to one work."""
    type: Literal["titles"] = "titles"
    source_lang: str
    target_lang: str
    titles: list[Block]
    glossary: dict[str, list[PinnedTerm]] = {}     # by title id


LeaseInput = Annotated[Union[TranslateInput, RenderInput, TitlesInput], Field(discriminator="type")]


class Lease(Message):
    lease_id: str
    job_id: str
    stage: str
    work_id: str
    section_id: str
    expires_at: datetime
    input: LeaseInput
    config: dict[str, Any] = {}     # the stage config snapshot the worker must use
    config_hash: str


class LeaseBatch(Message):
    leases: list[Lease] = []
    next_poll_s: int = 0


class Heartbeat(Message):
    worker_id: str
    lease_ids: list[str]
    progress: dict[str, float] | None = None   # lease id -> fraction done
