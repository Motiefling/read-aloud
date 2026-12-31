"""The HTML inside an e-book as paragraphs, for the EPUB and MOBI readers.

Tolerant on purpose: e-books are full of unclosed tags and vendor extensions, which ``html.parser`` copes with
and an XML parser would refuse.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from html.parser import HTMLParser

BLOCK_TAGS = frozenset("""p div h1 h2 h3 h4 h5 h6 li blockquote pre tr td th section article aside header footer
    figcaption dd dt dl ul ol table center hr br""".split())
HEADING_TAGS = frozenset(["h1", "h2", "h3", "h4", "h5", "h6"])
SKIP_TAGS = frozenset(["script", "style", "head", "title", "svg", "nav"])

SCENE_BREAK = "* * *"
_ZERO_WIDTH = re.compile("[\u200b-\u200f\u2028\u2029\ufeff\u00ad]")
_NOTE_MARK = re.compile(r"[\s\d*†‡§\[\],]+")
_LIKE_A_TITLE = re.compile(r"\w.{0,58}[^\s.,;:…]|\w", re.DOTALL)


@dataclass
class Paragraphs:
    texts: list[str] = field(default_factory=list)
    headings: list[bool] = field(default_factory=list)
    anchors: dict[str, int] = field(default_factory=dict)      # element id -> the paragraph it is in or before

    def opening_title(self, start: int = 0, end: int | None = None) -> str | None:
        """What a chapter calls itself: the headings it opens with ("Chapter 1" and its name are often two), or a
        short first line that isn't a sentence, since many books don't mark their headings as such."""
        if self.headings[start:end][:1] != [True]:
            first = self.texts[start] if len(self.texts[start:end]) > 1 else ""
            return first if _LIKE_A_TITLE.fullmatch(first) and len(first.split()) <= 10 else None
        found: list[str] = []
        for text, heading in zip(self.texts[start:end], self.headings[start:end]):
            if not heading or len(found) == 2 or (found and len(found[0].split()) > 3):
                break
            found.append(text)
        return ": ".join(t.rstrip(" .:") for t in found)[:160] or None


def clean(text: str) -> str:
    text = _ZERO_WIDTH.sub("", text)
    text = re.sub(r"[.․]{4,}", "…", text)              # leaders
    text = re.sub(r"[-_=*~]{4,}", " ", text)           # rules drawn with punctuation
    return " ".join(text.split())


class _Collector(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.out = Paragraphs()
        self.buffer: list[str] = []
        self.heading = False
        self.skipping = 0
        self.raised: list[str] | None = None          # the text of a <sup>, until it ends

    def flush(self) -> None:
        text = clean("".join(self.buffer))
        if text:
            self.out.texts.append(text)
            self.out.headings.append(self.heading)
        elif "\xa0" in "".join(self.buffer):         # "<p>&nbsp;</p>": a line left empty on purpose
            self._scene_break()
        self.buffer = []

    def _scene_break(self) -> None:
        if self.out.texts and self.out.texts[-1] != SCENE_BREAK and not self.out.headings[-1]:
            self.out.texts.append(SCENE_BREAK)
            self.out.headings.append(False)

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag in SKIP_TAGS:
            self.skipping += 1
        self._open(tag, attrs)

    def handle_startendtag(self, tag: str, attrs) -> None:
        self._open(tag, attrs)

    def _open(self, tag: str, attrs) -> None:
        if tag in BLOCK_TAGS and not self.skipping:
            self.flush()
            if tag == "hr":
                self._scene_break()
            if tag != "br":                            # a heading can run over two lines
                self.heading = tag in HEADING_TAGS
        for name, value in attrs:
            if value and (name == "id" or (name == "name" and tag == "a")):
                self.out.anchors.setdefault(value, len(self.out.texts))
        if tag == "sup" and not self.skipping:
            self.raised = []

    def handle_endtag(self, tag: str) -> None:
        if tag in SKIP_TAGS:
            self.skipping = max(0, self.skipping - 1)
        elif self.skipping:
            return
        elif tag == "sup" and self.raised is not None:
            self._raised_ends()
        elif tag in BLOCK_TAGS:
            self.flush()
            self.heading = False

    def _raised_ends(self) -> None:
        """Leaves out note numbers ("reason.<sup>14</sup>"), keeps "2<sup>nd</sup>" and "10<sup>6</sup>"."""
        text, self.raised = "".join(self.raised or []), None
        before = "".join(self.buffer)[-1:]
        if before.isdigit() or not _NOTE_MARK.fullmatch(text):
            self.buffer.append(text)

    def handle_data(self, data: str) -> None:
        if not self.skipping:
            (self.buffer if self.raised is None else self.raised).append(data)

    def finish(self) -> Paragraphs:
        self.close()
        if self.raised is not None:
            self._raised_ends()
        self.flush()
        while self.out.texts[-1:] == [SCENE_BREAK]:
            self.out.texts.pop()
            self.out.headings.pop()
        return self.out


def paragraphs_of(html: str) -> Paragraphs:
    collector = _Collector()
    collector.feed(html)
    return collector.finish()


def with_title(title: str | None, texts: list[str]) -> tuple[str, ...]:
    """The chapter's text, opened by its title unless it already says so itself."""
    def plain(s: str) -> str:
        return "".join(c for c in s.lower() if c.isalnum())
    if title and texts and plain(title)[:60] not in plain(" ".join(texts[:4]))[:400]:
        return (title, *texts)
    return tuple(texts)
