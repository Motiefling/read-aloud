"""Response models of the /api/v2 catalog."""

from __future__ import annotations

from pydantic import BaseModel, Field

from .schemas import WorkSummary


class CatalogItem(WorkSummary):
    in_library: bool = Field(description="on the caller's shelf")
    tags: list[str] = Field(description="the caller's own")


class CatalogPage(BaseModel):
    total: int
    offset: int
    limit: int
    works: list[CatalogItem]


class TagCount(BaseModel):
    tag: str
    works: int = Field(description="how many works on their shelf have it")
