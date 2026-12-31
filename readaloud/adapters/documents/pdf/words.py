"""An English word list, and joining words that a line break cut in two.

The list settles whether a hyphen at the end of a line belongs to the word. It is made from the pronunciation
dictionaries of misaki (hexgrad, Apache 2.0), the ones Kokoro uses.
"""

from __future__ import annotations

import functools
import gzip
import re
import unicodedata
from pathlib import Path

_INVISIBLE = re.compile("[\u00ad\u200b-\u200f\u202a-\u202e\ufeff]")
_FANCY = re.compile("[\ufb00-\ufb06\U0001d400-\U0001d7ff]")
_CHINESE = re.compile(r"[\u3000-\u303f\u3400-\u9fff\uff00-\uffef]{2}")

# Used only to sanity-check that the PDF's text layer decodes to real English.
COMMON_WORDS = frozenset(
    """the of and to in a is that it for as was with be by on not this are or an
    which but from at have has he his they we their one all can what there been
    would when who will more if no so than its into about them may such these
    other some only also could must does did our out over any first new""".split()
)
# Prefixes where a line-break hyphen is a real hyphen, not a typesetting break.
# "self-\nsufficient" must stay "self-sufficient"; "univer-\nsalizable" must
# become "universalizable".
REAL_HYPHEN_PREFIXES = {
    "self", "non", "anti", "pre", "post", "semi", "quasi", "multi", "inter",
    "intra", "sub", "super", "counter", "well", "ill", "co", "ex", "un", "mid",
    "over", "under", "cross", "meta", "neo", "pseudo", "pro", "socio", "psycho",
    "extra", "ultra", "trans", "proto", "para", "pan", "micro", "macro", "mono",
    "poly", "twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty",
    "ninety", "nineteenth", "twentieth", "eighteenth", "long", "short", "high",
    "low", "new", "old", "first", "second", "third", "life", "world", "value",
}


@functools.lru_cache(maxsize=1)
def english_words() -> frozenset[str]:
    return frozenset(gzip.decompress((Path(__file__).parent / "words.txt.gz").read_bytes()).decode().split())


def _is_word(word: str, words: frozenset[str]) -> bool:
    """Dictionary lookup that knows about plurals and the commoner endings.

    The word list has "consequence" but not "consequences", and treating
    the plural as unknown kept the hyphen in "con-sequences".
    """
    word = word.lower()
    if word in words:
        return True
    for ending, restore in (
        ("s", ""), ("es", ""), ("ies", "y"), ("ed", ""), ("ed", "e"),
        ("ing", ""), ("ing", "e"), ("ly", ""), ("er", ""), ("ers", ""),
    ):
        if word.endswith(ending) and len(word) - len(ending) >= 3:
            if word[: -len(ending)] + restore in words:
                return True
    return False


def _dehyphenate(prev: str, nxt: str) -> str | None:
    """Join 'univer-' + 'salizable'; keep the hyphen in 'self-' + 'sufficient'."""
    m = re.search(r"([A-Za-z]{2,})([‐‑\-])\s*$", prev)
    if not m or not nxt[:1].islower():
        return None
    head = m.group(1)
    tail = re.match(r"[^\W\d_]*", nxt).group(0).lower()
    keep = head.lower() in REAL_HYPHEN_PREFIXES
    words = english_words()
    if head.isupper():
        keep = True                          # "VC-dimension", "AI-based"
    elif head[:1].islower():
        # Proper nouns are left to the prefix list: "Cor-" and "nell" are
        # both in the dictionary, but "Cornell" is one name.
        #
        # The dictionary settles most cases outright: "probability" is a
        # word, so "proba-" was a break; "alwaysminus" is not while "always"
        # and "minus" are, so "always-minus" was a compound all along.
        if _is_word(head + tail, words):
            keep = False
        elif _is_word(head, words) and _is_word(tail, words):
            keep = True
    if keep:
        return prev.rstrip() + nxt          # genuine compound: keep the hyphen
    return prev[: m.start(2)] + nxt          # typesetting break: drop it


def join(text: str, piece: str) -> str:
    """Two lines as one text. Chinese is set without spaces, so it gets none at a line break either."""
    joined = _dehyphenate(text, piece)
    if joined is not None:
        return joined
    text = text.rstrip()
    return text + ("" if _CHINESE.fullmatch(text[-1:] + piece[:1]) else " ") + piece


def _close_gaps(text: str) -> str:
    """Some programs set a space after a ligature, so "beneﬁt" arrives as "beneﬁ t". No English word ends in fi,
    fl, ffi or ffl. Plenty end in ff, so that one is closed only if the whole is a word and its first half isn't."""
    text = re.sub(r"([ﬁﬂﬃﬄ]) (?=[a-z])", r"\1", text)

    def closed(m: re.Match) -> str:
        head, words = m[1] + "ff", english_words()
        return head + m[2] if (head + m[2]).lower() in words and head.lower() not in words else m[0]
    return re.sub(r"([A-Za-z]*)ﬀ ([a-z]+)", closed, text)


def plain_letters(text: str) -> str:
    """Ligatures and mathematical letters as ordinary ones, and no invisible characters."""
    text = _INVISIBLE.sub("", _close_gaps(text)).replace("↵", "ff")        # LaTeX's old fonts: "di↵erent"
    return _FANCY.sub(lambda m: unicodedata.normalize("NFKC", m[0]), " ".join(text.split()))
