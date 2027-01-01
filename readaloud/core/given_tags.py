"""Catalog tags a book gets by itself (DESIGN_LOG D48): what kind of work it is, and its genre on the site it comes from.

A site's genre is a shelf that often holds two things ("都市言情" is city life or romance), and it doesn't say which of
them a book is. So one shelf is one tag that names both. Shelves that say nothing ("其他类型", other) have none.
"""

from __future__ import annotations

from collections.abc import Iterable

from ..base.vocab import WorkKind

_KINDS = {
    WorkKind.WEB_SERIAL: "light novel",
    WorkKind.AO3: "fan fiction",
    WorkKind.UPLOAD_EPUB: "epub",
    WorkKind.UPLOAD_MOBI: "mobi",
    WorkKind.UPLOAD_PDF: "pdf",
}

_GENRES = {
    "fantasy": ("玄幻奇幻", "玄幻魔法"),
    "wuxia & xianxia": ("武俠仙俠", "武侠修真"),
    "urban & romance": ("都市言情",),
    "history & military": ("軍事歷史", "历史军事"),
    "games & sports": ("網游競技", "网游竞技"),
    "sci-fi & supernatural": ("科幻靈異",),
    "sci-fi": ("科幻小说",),
    "horror & supernatural": ("恐怖灵异",),
    "fan fiction": ("同人漫画",),
    "anime": ("二次元",),
}
_BY_SHELF = {shelf: tag for tag, shelves in _GENRES.items() for shelf in shelves}


def kind_tags(kind: WorkKind) -> list[str]:
    return [_KINDS[kind]] if kind in _KINDS else []


def genre_tags(site_genres: Iterable[str]) -> list[str]:
    """In English, without the shelves nobody has put into English yet."""
    return list(dict.fromkeys(_BY_SHELF[g] for g in site_genres if g in _BY_SHELF))


def has_genre(given: Iterable[str]) -> bool:
    return any(tag in _GENRES for tag in given)
