"""Response models of the /api/v2 catalog."""

from __future__ import annotations

from pydantic import BaseModel, Field

from .schemas import WorkSummary


class CatalogItem(WorkSummary):
    in_library: bool = Field(description="on the caller's shelf")
    tags: list[str] = Field(description="its genres on the site it comes from, in English, and the caller's own tags")


class CatalogPage(BaseModel):
    total: int
    offset: int
    limit: int
    works: list[CatalogItem]


class TagCount(BaseModel):
    tag: str
    works: int = Field(description="how many works the caller can see have it")
