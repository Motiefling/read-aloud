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
    max_concurrency: int = 1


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
    tag: dict = field(default_factory=dict, compare=False)   # caller's bookkeeping, echoed back


@dataclass(frozen=True)
class GenerationResult:
    text: str
    finish_reason: str | None = None      # 'stop', 'length', ...
    output_tokens: int = 0
    seconds: float = 0.0


class EngineUnavailable(RuntimeError):
    """The engine can't serve requests right now (not started, crashed, asleep)."""


class TranslationEngine(Protocol):
    id: str
    capabilities: EngineCapabilities

    def version(self) -> str: ...
    def generate(self, requests: list[GenerationRequest]) -> list[GenerationResult]:
        """Results in request order. Raises ``EngineUnavailable`` if it can't run them."""
        ...
