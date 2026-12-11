from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

CONTRACT = "v1"


class Message(BaseModel):
    """Base for top-level v1 messages. Unknown fields are ignored, so a newer sender may add
    optional fields without breaking an older receiver."""
    model_config = ConfigDict(extra="ignore", frozen=True)
    contract: Literal["v1"] = "v1"


class Part(BaseModel):
    """Base for nested parts (no ``contract`` field of their own)."""
    model_config = ConfigDict(extra="ignore", frozen=True)
