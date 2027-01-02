"""Effects on a finished voice: pitch, tone and the like. Adapter: WORLD and pedalboard."""

from __future__ import annotations

from typing import Any, Protocol

from ...base.models import PostOp


class VoiceEffects(Protocol):
    supported: frozenset[str]         # names of effects (``PostOp.op``) that can be made on this machine

    def apply(self, samples: Any, sample_rate: int, post: tuple[PostOp, ...]) -> Any:
        """In the order given. Raises ValueError for an effect or setting it doesn't know."""
        ...
