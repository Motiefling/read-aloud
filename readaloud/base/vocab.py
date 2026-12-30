"""Names shared by every layer: stages, states, pools. Plain string enums, so values
read the same in the database, in JSON and in code."""

from __future__ import annotations

from enum import Enum


class Stage(str, Enum):
    ACQUIRE = "acquire"
    NORMALIZE = "normalize"
    TRANSLATE = "translate"
    SPEECH_PREP = "speech_prep"
    VALIDATE = "validate"
    RENDER = "render"


class StageState(str, Enum):
    DONE = "done"
    FAILED = "failed"
    SKIPPED = "skipped"


class JobState(str, Enum):
    PENDING = "pending"
    LEASED = "leased"
    DONE = "done"
    FAILED = "failed"
    CANCELLED = "cancelled"


ACTIVE_JOB_STATES = (JobState.PENDING, JobState.LEASED)


class Pool(str, Enum):
    ACQUIRE = "acquire"      # runs on the server
    TRANSLATE = "translate"  # GPU worker
    RENDER = "render"        # GPU worker


STAGE_POOL = {
    Stage.ACQUIRE: Pool.ACQUIRE,
    Stage.NORMALIZE: Pool.ACQUIRE,
    Stage.TRANSLATE: Pool.TRANSLATE,
    Stage.SPEECH_PREP: Pool.RENDER,
    Stage.VALIDATE: Pool.TRANSLATE,
    Stage.RENDER: Pool.RENDER,
}


class AcquireState(str, Enum):
    PENDING = "pending"
    ACTIVE = "active"
    DONE = "done"
    FAILED = "failed"


class Alignment(str, Enum):
    FULL = "full"   # per-block timings recorded
    NONE = "none"   # legacy MP3s and unaligned translations


class Visibility(str, Enum):
    """Who can see a work (the catalog model, DESIGN_LOG D12): everyone, or only whoever added it."""
    CATALOG = "catalog"
    PRIVATE = "private"


class WorkKind(str, Enum):
    WEB_SERIAL = "web_serial"
    UPLOAD_EPUB = "upload_epub"
    UPLOAD_PDF = "upload_pdf"
    UPLOAD_MOBI = "upload_mobi"
    AO3 = "ao3"

    @property
    def is_upload(self) -> bool:
        return self.value.startswith("upload_")


class FailureKind(str, Enum):
    RETRYABLE = "retryable"
    PERMANENT = "permanent"
    OOM = "oom"
