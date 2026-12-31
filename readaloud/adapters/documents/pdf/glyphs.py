"""A page's text layer, with the characters put right that the PDF forgot to name."""

from __future__ import annotations

import collections
import re
from typing import Sequence

import pymupdf

from .words import COMMON_WORDS, english_words

UNKNOWN = "�"


def _reverse_cmaps(page: pymupdf.Page) -> dict[str, dict[int, str]]:
    """Glyph number -> character, from each embedded font's own cmap table.

    Keyed by the name spans report, which drops the subset prefix, so two
    subsets of one typeface ("ABCDEF+Arial-BoldMT", "GHIJKL+Arial-BoldMT")
    share an entry. They keep the typeface's glyph numbers, so their tables
    agree; a glyph they disagree on is left out rather than guessed.
    """
    maps: dict[str, dict[int, str]] = {}
    clashes: dict[str, set] = collections.defaultdict(set)
    for xref, _, _, basefont, _, _ in page.get_fonts():
        name = basefont.split("+", 1)[-1]
        table = maps.setdefault(name, {})
        try:
            buffer = page.parent.extract_font(xref)[3]
            font = pymupdf.Font(fontbuffer=buffer) if buffer else None
        except Exception:
            font = None
        if font is None:
            continue
        for cp in font.valid_codepoints():
            gid = font.has_glyph(cp)
            if not gid:
                continue
            if table.get(gid, chr(cp)) != chr(cp):
                clashes[name].add(gid)
            table[gid] = chr(cp)
    for name, gids in clashes.items():
        for gid in gids:
            maps[name].pop(gid, None)
    return maps


def _offset_score(gids: Sequence[int], offset: int) -> tuple:
    """(share of letters in real words, letters) for one candidate offset.

    Words made of a handful of letters do not count. A TeX maths font builds
    a tall bracket from one piece repeated, and under the wrong offset its
    glyphs spelled "MMM" -- a word, to the dictionary -- and were "repaired"
    into the equations.
    """
    words = english_words() or COMMON_WORDS
    text = "".join(" " if g == 3 else chr(g + offset) for g in gids)
    tokens = re.findall(r"[A-Za-z]+", text)
    letters = sum(len(t) for t in tokens)
    real = [t for t in tokens if len(t) >= 3 and t.lower() in words]
    if len(set("".join(real).lower())) < 6:
        return 0.0, letters
    return sum(len(t) for t in real) / letters, letters


def _guess_glyph_offset(gids: Sequence[int]) -> int | None:
    """The fixed offset from glyph number to character, for a font with no map.

    A TrueType font with no cmap still keeps its glyphs in a standard order,
    so its letters are a constant distance from their glyph numbers: 29 for
    the classic Macintosh order, other values for other subsets. The right
    one is the one that turns the run into words. Glyph 3 is the space in
    every order seen.

    Scored by the share of letters that land in real words of three letters
    or more. Counting words instead let a wrong offset reach a third by
    chance, through two-letter scraps, while a right one on a run of URLs
    ("aboutala", "updatedpolicymanual") scored under a half.
    """
    scores = []
    for offset in range(20, 40):
        share, letters = _offset_score(gids, offset)
        if letters < 12:
            continue
        scores.append((share, offset))
    if not scores:
        return None
    scores.sort(reverse=True)
    best, offset = scores[0]
    runner_up = scores[1][0] if len(scores) > 1 else 0.0
    return offset if best >= 0.3 and best >= runner_up * 3 else None


def _without_pictures(page: pymupdf.Page, kind: str, flags: int = pymupdf.TEXTFLAGS_DICT) -> dict:
    """page.get_text() encodes every picture again, a third of a second for each scanned page."""
    return page.get_text(kind, flags=flags & ~pymupdf.TEXT_PRESERVE_IMAGES)


def page_dict(page: pymupdf.Page) -> dict:
    """The page's text, and where its pictures are (blocks of type 1)."""
    found = _named_text(page)
    found["blocks"] += [{"type": 1, "bbox": image["bbox"]} for image in page.get_image_info()]
    return found


def _named_text(page: pymupdf.Page) -> dict:
    """page.get_text("dict"), with glyphs the PDF forgot to name put right.

    A font's ToUnicode map says which character each glyph is. Chrome's "Save
    as PDF" writes it short: one of these readings mapped "a" to "w" and
    stopped, leaving x, y and z out. MuPDF then reports the bare glyph number
    as the character, and Arial's glyph 92, "y", comes out as character 92,
    a backslash -- "librar\\", "e[pression", "Core ValXes". A fourth font had
    no map at all, so whole lines came out as "O[[W!" for "http:".

    Reading the page a second time with that fallback switched off marks the
    unnamed glyphs with U+FFFD, so exactly those are repaired, from the
    font's own cmap where it has one and from its glyph order where it does
    not. A glyph that cannot be worked out is left as it was. The two
    readings split their spans differently, so the marked glyphs are matched
    up by where they sit on the page, not by span.
    """
    try:
        plain = _without_pictures(
            page, "rawdict", pymupdf.TEXTFLAGS_DICT & ~pymupdf.TEXT_CID_FOR_UNKNOWN_UNICODE)
    except Exception:
        return _without_pictures(page, "dict")

    def chars(rawdict: dict):
        for block in rawdict.get("blocks", []):
            for line in block.get("lines", []):
                for span in line.get("spans", []):
                    for ch in span.get("chars", []):
                        yield span, ch

    def spot(ch: dict) -> tuple:
        x, y = ch.get("origin", (0.0, 0.0))
        return (round(x, 1), round(y, 1))

    marked = [(span, ch) for span, ch in chars(plain) if ch.get("c") == UNKNOWN]
    if not marked:
        return _without_pictures(page, "dict")

    # The glyph numbers come from the default reading. Its layout is not
    # used: it breaks the span at every glyph it guessed, and those breaks
    # became spaces inside words ("P rofessional"). Matched by font as well
    # as position: one paper draws a word space in Times over the heading
    # font's own, and the Times space, character 32, was "repaired" as the
    # heading's glyph 32 -- "DATA PRIVACY6".
    glyphs = {
        (span.get("font", ""), spot(ch)): ch.get("c", "")
        for span, ch in chars(_without_pictures(page, "rawdict"))
    }
    marked = [
        (span, ch, glyphs.get((span.get("font", ""), spot(ch)), ""))
        for span, ch in marked
    ]
    maps = _reverse_cmaps(page)

    # Each font's unnamed glyphs, in reading order, with a word break
    # wherever the page has one. That break may be drawn in another font
    # entirely: a cover set each word of its title as a run of its own with
    # a Times space between, and run together, "BLUEPRINTFORANAI" scored as
    # no words at all under the right offset.
    glyph_of = {id(ch): glyph for _, ch, glyph in marked}
    unknown: dict[str, list[int]] = collections.defaultdict(list)
    for block in plain.get("blocks", []):
        for line in block.get("lines", []):
            owed = set(unknown)
            for span in line.get("spans", []):
                name = span.get("font", "")
                for ch in span.get("chars", []):
                    if ch.get("c") != UNKNOWN:
                        if ch.get("c", "").isspace():
                            owed = set(unknown)
                        continue
                    glyph = glyph_of.get(id(ch), "")
                    if len(glyph) != 1:
                        continue
                    if name in owed:
                        unknown[name].append(3)
                        owed.discard(name)
                    unknown[name].append(ord(glyph))
    offsets = {
        name: _guess_glyph_offset(gids)
        for name, gids in unknown.items()
        if not any(g in maps.get(name, {}) for g in gids)
    }
    # A font with only a word or two -- a date under a title -- is too little
    # to guess from. If the page's other unmapped text agreed on one offset,
    # and that offset turns this font's glyphs into words too, it is the
    # same producer's subsetting, and the same order.
    agreed = {o for o in offsets.values() if o is not None}
    if len(agreed) == 1:
        offset = agreed.pop()
        for name, gids in unknown.items():
            if name in offsets and offsets[name] is None:
                share, letters = _offset_score(gids, offset)
                if letters >= 4 and share >= 0.5:
                    offsets[name] = offset

    def repair(name: str, char: str) -> str:
        gid = ord(char)
        table = maps.get(name, {})
        if gid in table:
            return table[gid]
        if gid == 3:
            # The space, even in a font with too little else to go on: left
            # as it was, it is the control character U+0003.
            return " "
        offset = offsets.get(name)
        if offset is not None:
            # The offset holds for the ASCII block only; past it the order
            # is the font's own, and a guess there is an invented character.
            guess = chr(gid + offset)
            return guess if " " < guess <= "~" else ""
        return char

    for span, ch, glyph in marked:
        if len(glyph) == 1:
            ch["c"] = repair(span.get("font", ""), glyph)
    # Back into the shape get_text("dict") gives: each span's text in place
    # of its characters.
    for block in plain.get("blocks", []):
        for line in block.get("lines", []):
            for span in line.get("spans", []):
                span["text"] = "".join(ch["c"] for ch in span.pop("chars", []))
    return plain
