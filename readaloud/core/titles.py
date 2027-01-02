"""Chapter and book titles: which ones still need English, and how a chapter's number is kept.

"第五百九十六章 北斗七星" is taken apart: the number is read here, so only "北斗七星" is translated and the
model can't get the number wrong. The result is stored as "Chapter 596: The Big Dipper"."""

from __future__ import annotations

import re

from .validation.patterns import cjk_count, ideograph_count, tone_pinyin_words

MAX_CHARS = 200
_DIGITS = {c: i for i, c in enumerate("零一二三四五六七八九")} | {"〇": 0, "两": 2, "兩": 2}
_UNITS = {"十": 10, "百": 100, "千": 1000}
_MIXED = re.compile(rf"(.*(?:千(?=...$)|百(?=..$)))([{''.join(_DIGITS)}]+)")     # 一千零二一 is 1021, 一千一零零 is 1100
_NUMBER = r"第\s*([\d" + "".join(_DIGITS) + "".join(_UNITS) + r"万萬]+)\s*"
_AFTER = r"\s*[:：、.，\-—]?\s*"
# Sites also put the book's or the volume's name before the number ("上门龙婿 第2198章"); in the middle only 章 counts,
# since 第一回 can be ordinary words there.
_HEAD = re.compile(rf"^\s*{_NUMBER}[章回节節話话]{_AFTER}|^.*?{_NUMBER}章{_AFTER}")
# What authors add for their readers ("（求月票）", "求月票！"), and a bracket the site cut off, except "（上": which part it is.
_NOTE = re.compile(r"\s*(?:[（(](?:[^（()）]*[求更票訂订閱阅][^（()）]*[)）]|(?![上中下\d一二三四五六七八九十]{1,3}$)[^（()）]*)"
                   r"|求(?:月票|推薦票|推荐票|訂閱|订阅|收藏)[！!。~～]*)$")
_CUT_PART = re.compile(r"[（(]([^（()）]{1,3})$")


def chinese_number(text: str) -> int | None:
    """596 for 五百九十六, 五九六 or 596."""
    if text.isdecimal():
        return int(text)
    if all(c in _DIGITS for c in text):
        return int("".join(str(_DIGITS[c]) for c in text))
    if m := _MIXED.fullmatch(text):
        return (chinese_number(m[1]) or 0) + chinese_number(m[2])
    total = below = digit = 0
    for c in text:
        if c in _DIGITS:
            digit = _DIGITS[c]
        elif c in _UNITS:
            below += (digit or 1) * _UNITS[c]
            digit = 0
        elif c in "万萬":
            total, below, digit = (total + below + digit) * 10_000, 0, 0
        else:
            return None
    return total + below + digit


def split(title: str) -> tuple[int | None, str]:
    """(the chapter's number in the book, what is left to translate)."""
    m = _HEAD.match(title)
    number = chinese_number(m.group(1) or m.group(2)) if m else None
    rest = title.strip() if number is None else title[m.end():].strip()
    return number, _CUT_PART.sub(r"（\1）", _NOTE.sub("", rest)) or rest


def join(number: int | None, english: str) -> str:
    english = english[:1].upper() + english[1:]
    if number is None:
        return english
    return f"Chapter {number}: {english}" if english else f"Chapter {number}"


def needs_english(title: str | None, translated: str | None) -> bool:
    """Also when the old app left Chinese in the English title."""
    return bool(title) and ideograph_count(title) > 0 and (not translated or cjk_count(translated) > 0)


def usable(english: str) -> bool:
    return bool(english) and len(english) <= MAX_CHARS and any(c.isalnum() for c in english) \
        and not cjk_count(english) and not tone_pinyin_words(english)
