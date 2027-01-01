"""The paragraphs of a text written in HTML by its author, with words in italics, line breaks and quotes inside them.
(The novel sites put one paragraph per line, so their text needs none of this.)"""

from __future__ import annotations

import re

from bs4 import NavigableString

_BLOCKS = """p div h1 h2 h3 h4 h5 h6 li ul ol dl dt dd blockquote pre table tr td th hr br center details summary
    figure figcaption section article aside""".split()
_ZERO_WIDTH = re.compile("[\u200b-\u200f\u2028\u2029\ufeff\u00ad]")
_NOTE_MARK = re.compile(r"\s*[\[(]?\s*(?:\d{1,3}|[*†‡]+)\s*[\])]?\s*")


def paragraphs(element) -> list[str]:
    """Changes ``element``. Lines without a letter or digit (a row of stars between two scenes) are left out."""
    for el in element(["script", "style", "img", "audio", "video", "iframe"]):
        el.decompose()
    for el in element("sup"):                            # a note's number, but not the "nd" of "2nd"
        before = el.previous_sibling
        if _NOTE_MARK.fullmatch(el.get_text()) and not str(before or "")[-1:].isdigit():
            el.decompose()
    for text in element.find_all(string=True):           # a line that ends in the page's source ends nothing
        if type(text) is NavigableString:
            text.replace_with(NavigableString(re.sub(r"\s+", " ", text)))
    for el in element(_BLOCKS):
        el.insert_before("\n")
        el.insert_after("\n")
    lines = (" ".join(_ZERO_WIDTH.sub("", line).split()) for line in element.get_text().split("\n"))
    return [line for line in lines if any(c.isalnum() for c in line)]
