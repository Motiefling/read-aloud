"""Translation engine: messages in, text out. Adapters: vLLM (production), HF (reference).

Features depend on declared capabilities, not on the engine's name: without
``supports_token_block`` the translate stage still runs, and leaked Chinese is caught by the
validate checks and retried instead of prevented at sampling time.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol


@dataclass(frozen=True)
class EngineCapabilities:
    supports_batching: bool = False       # many requests in flight at once
    supports_token_block: bool = False    # can forbid CJK tokens at sampling time
    reports_forced_choices: bool = False  # can tell where that changed what the model would have written
    max_concurrency: int = 1


@dataclass(frozen=True)
class ForcedChoice:
    """A place where the model's first choice was Chinese, which the token block forbids."""
    at: int                               # position in the result's text
    wanted: bytes                         # UTF-8; a rare character may come in pieces, and then this is the first


@dataclass(frozen=True)
class GenerationRequest:
    messages: tuple[dict, ...]
    temperature: float
    top_p: float = 1.0
    top_k: int | None = None
    repetition_penalty: float = 1.0
    max_tokens: int = 4096
    seed: int | None = None
    token_block: bool = False
    report_forced: bool = False
    tag: dict = field(default_factory=dict, compare=False)   # caller's bookkeeping, echoed back


@dataclass(frozen=True)
class GenerationResult:
    text: str
    finish_reason: str | None = None      # 'stop', 'length', ...
    output_tokens: int = 0
    seconds: float = 0.0
    forced: tuple[ForcedChoice, ...] = ()


class EngineUnavailable(RuntimeError):
    """The engine can't serve requests right now (not started, crashed, asleep)."""


class TranslationEngine(Protocol):
    id: str
    capabilities: EngineCapabilities

    def version(self) -> str: ...
    def generate(self, requests: list[GenerationRequest]) -> list[GenerationResult]:
        """Results in request order. Raises ``EngineUnavailable`` if it can't run them."""
        ...
