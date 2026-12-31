"""What the cleaning passes work on: positioned runs of text, the lines they form, and paragraphs."""

from __future__ import annotations

import collections
import re
from dataclasses import dataclass
from typing import Sequence

# PyMuPDF span flag bits
FLAG_SUPERSCRIPT = 1 << 0
FLAG_ITALIC = 1 << 1
FLAG_BOLD = 1 << 4
# Text that finishes a sentence, allowing for a closing quote or bracket.
SENTENCE_END = re.compile(r"[.!?:;…][\"'”’)\]]*$")
REFERENCE_HEADINGS = re.compile(
    r"^\s*(?:[ivxlcdm]+\.?\s+|\d+\.?\s+)?"
    r"(references?|bibliograph(?:y|ical\s+notes?)|works?\s+cited|further\s+reading"
    r"|notes?|endnotes?|literature\s+cited|sources?\s+consulted|reference\s+list)"
    r"\s*:?\s*$",
    re.IGNORECASE,
)
# Lines removed as tables or figures: gone from the narration, but still part
# of the page's layout for the passes that reason about position.
LAYOUT_DROPS = ("table", "figure", "caption")
# Lines removed as page furniture, which still mark where the page's own
# running head and folio sit.
PRINTED_APPARATUS = ("running head/foot", "page number")


@dataclass
class Frag:
    """One positioned run of text, exactly as the PDF emitted it."""
    text: str
    x0: float
    y0: float
    x1: float
    y1: float
    size: float
    bold: bool
    block: int
    column: int = 0
    margin: bool = False     # sits in a narrow apparatus band, not a text column
    italic: bool = False

    @property
    def cy(self) -> float:
        return (self.y0 + self.y1) / 2.0

    @property
    def cx(self) -> float:
        return (self.x0 + self.x1) / 2.0


@dataclass
class Line:
    """A visual line: the fragments a reader sees as one line of type."""
    text: str
    x0: float
    y0: float
    x1: float
    y1: float
    size: float
    bold: bool
    page: int
    block: int
    column: int = 0
    margin: bool = False            # from a pull-quote / side-note band
    drop: str | None = None      # why this line was discarded, if it was


@dataclass
class Paragraph:
    text: str
    kind: str          # "body" | "heading"
    page: int


def text_margin(values: Sequence[float]) -> float:
    """The margin most lines actually use.

    Deliberately the mode and not the extreme: on a typical page the minimum
    x0 belongs to a page number or a displayed equation, and taking it would
    make every ordinary body line look indented.
    """
    counts = collections.Counter(round(v) for v in values)
    return float(counts.most_common(1)[0][0]) if counts else 0.0


def body_type(frags: Sequence[Frag]) -> float:
    """The size most of the page's characters are set in."""
    weight: collections.Counter = collections.Counter()
    for f in frags:
        weight[round(f.size * 2) / 2] += len(f.text.strip())
    return weight.most_common(1)[0][0] if weight else 10.0


def body_size(pages: Sequence[list[Line]]) -> float:
    """Modal font size, weighted by how much text is set in it."""
    weight: dict[float, int] = collections.defaultdict(int)
    for lines in pages:
        for ln in lines:
            if not ln.drop:
                weight[round(ln.size * 2) / 2] += len(ln.text.strip())
    if not weight:
        return 10.0
    return max(weight.items(), key=lambda kv: kv[1])[0]
