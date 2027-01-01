"""Response models of the /api/v2 catalog."""

from __future__ import annotations

from pydantic import BaseModel, Field

from .schemas import WorkSummary


class CatalogItem(WorkSummary):
    in_library: bool = Field(description="on the caller's shelf")
    tags: list[str] = Field(description="the caller's own; nobody else sees them")
    catalog_tags: list[str] = Field(description="of the work, the same for everybody")


class CatalogPage(BaseModel):
    total: int
    offset: int
    limit: int
    works: list[CatalogItem]


class TagCount(BaseModel):
    tag: str
    works: int = Field(description="how many works the caller can see have it")
    shared: bool = Field(description="it is a catalog tag of some work; false: only the caller's own")


class TagChange(BaseModel):
    add: list[str] = []
    remove: list[str] = []


class CatalogTags(BaseModel):
    catalog_tags: list[str]
