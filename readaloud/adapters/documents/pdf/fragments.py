"""Positioned runs of text from a page, without sideways stamps and raised note numbers."""

from __future__ import annotations

import re
import statistics

from .model import FLAG_BOLD, FLAG_ITALIC, FLAG_SUPERSCRIPT, Frag

# C0 control characters. Ornament fonts (Wingdings and the like) map their
# glyphs to these, and a "\x01" read aloud is noise at best.
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
# A superscript marker is a very short run of digits/daggers -- never a word.
MARKER_TEXT = re.compile(r"^[\s\d†‡\*§¶,–\-\.]{1,8}$")


def _is_marker(span: dict, line_max_size: float) -> bool:
    """True for a superscript citation marker such as the '14' in 'reason.14'."""
    txt = span.get("text", "").strip()
    if not txt or not MARKER_TEXT.match(txt):
        return False
    if not txt.strip(" .,-–"):
        return False
    return _is_marker_size(span, line_max_size)


def _is_marker_size(span: dict, line_max_size: float) -> bool:
    """Set as a superscript, by its flag or by its size."""
    if span.get("flags", 0) & FLAG_SUPERSCRIPT:
        return True
    # Some producers never set the superscript flag; fall back on the marker
    # being set noticeably smaller than the rest of its line.
    size = span.get("size", 0.0)
    return bool(line_max_size and size <= line_max_size * 0.78)


def collect_frags(raw: dict) -> list[Frag]:
    """Read positioned text runs out of a page dictionary.

    The dictionary has the shape of page.get_text("dict"), which OCR gives too.
    """
    frags: list[Frag] = []
    for bi, block in enumerate(raw.get("blocks", [])):
        if block.get("type", 0) != 0:          # images
            continue
        for ln in block.get("lines", []):
            _, dy = ln.get("dir", (1.0, 0.0))
            if abs(dy) > 0.08:
                # Text running down the margin: the EBSCO/JSTOR stamp.
                continue

            spans = ln.get("spans", [])
            if not spans:
                continue
            line_max = max((s.get("size", 0.0) for s in spans), default=0.0)

            markers = [
                bool(sp.get("text", "").strip()) and _is_marker(sp, line_max)
                for sp in spans
            ]
            # "trust^{18,19,23–25}" is set as one span per number and one per
            # comma or dash between them. The punctuation alone does not look
            # like a marker -- a lone comma is not one -- so it stayed behind
            # as "trust,,–", and outnumbering the line's body-type spans, it
            # made the line look like small type and broke the paragraph
            # there. Set small beside a marker, it is part of one.
            for k, sp in enumerate(spans):
                txt = sp.get("text", "").strip()
                if (
                    txt and not markers[k]
                    and not txt.strip(",–-")
                    and _is_marker_size(sp, line_max)
                    and (
                        (k > 0 and markers[k - 1])
                        or (k + 1 < len(spans) and markers[k + 1])
                    )
                ):
                    markers[k] = True
            kept = []
            for sp, marker in zip(spans, markers):
                if marker:
                    continue
                kept.append(sp)

            text = CONTROL_CHARS.sub("", "".join(s.get("text", "") for s in kept))
            if not text.strip():
                continue
            sized = [
                s for s in kept if CONTROL_CHARS.sub("", s.get("text", "")).strip()
            ]
            if not sized:
                continue

            bbox = ln.get("bbox", (0.0, 0.0, 0.0, 0.0))
            frags.append(
                Frag(
                    text=text,
                    x0=bbox[0], y0=bbox[1], x1=bbox[2], y1=bbox[3],
                    size=round(statistics.median(
                        [s.get("size", 10.0) for s in sized]), 2),
                    bold=any(
                        (s.get("flags", 0) & FLAG_BOLD)
                        or "bold" in str(s.get("font", "")).lower()
                        for s in sized
                    ),
                    block=bi,
                    italic=sum(
                        len(s.get("text", "")) for s in sized
                        if (s.get("flags", 0) & FLAG_ITALIC)
                        or "italic" in str(s.get("font", "")).lower()
                    ) * 2 > sum(len(s.get("text", "")) for s in sized),
                )
            )
    return frags
