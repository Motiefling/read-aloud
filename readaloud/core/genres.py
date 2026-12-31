"""The genre a book site gives a novel, as one short list of English tags.

Sites write genres in Chinese (traditional or simplified) and each in its own way, often two in one
word. They are stored as the site wrote them and put into English here, when they are shown, so a
better list needs no new visit to the site. A word nobody knows is not shown.
"""

from __future__ import annotations

from collections.abc import Iterable

# English tag -> parts of a site's genre that mean it, simplified and traditional. Written like the
# tags people type (core/tags.py), so that "urban" from a site and "urban" from a person are one tag.
_MEANS = {
    "fantasy": ("玄幻", "奇幻", "魔法", "fantasy"),
    "xianxia": ("仙侠", "仙俠", "修真", "修仙"),
    "wuxia": ("武侠", "武俠"),
    "urban": ("都市",),
    "romance": ("言情", "恋爱", "戀愛", "爱情", "愛情", "romance"),
    "danmei": ("耽美", "纯爱", "純愛"),
    "historical": ("历史", "歷史"),
    "military": ("军事", "軍事"),
    "sci-fi": ("科幻", "science fiction"),
    "apocalypse": ("末世", "末日"),
    "games": ("游戏", "遊戲", "网游", "網游", "網遊", "电竞", "電競"),
    "sports": ("体育", "體育"),
    "horror": ("恐怖", "惊悚", "驚悚", "horror"),
    "supernatural": ("灵异", "靈異"),
    "mystery": ("悬疑", "懸疑", "推理", "侦探", "偵探", "mystery"),
    "time travel": ("穿越",),
    "rebirth": ("重生",),
    "fan fiction": ("同人",),
    "light novel": ("轻小说", "輕小說"),
    "school": ("校园", "校園"),
}


def english(site_genres: Iterable[str]) -> list[str]:
    """The tags for what a site wrote, in the order of the list above, each once."""
    said = [g.lower() for g in site_genres]
    return [tag for tag, words in _MEANS.items() if any(w in g for g in said for w in words)]


def written_as(tag: str, known: Iterable[str]) -> list[str]:
    """Which of the ``known`` site genres mean this tag (to look works up by it)."""
    return [g for g in known if tag in english([g])]
