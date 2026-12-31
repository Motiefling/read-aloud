"""Narrating a text that needs no translation: its sentences, each as it is shown and as it is said.

A novel in translation comes from our own prompt, in plain prose. Uploaded books and papers are written for the
eye: "e.g.", "pp. 12–14", web addresses, and after every other claim who said so. What is shown stays as written.
What is said differs sentence by sentence, so the two always match up for read-along.

The speech layer keeps one sentence per line, each ending in a newline (``speech_prep.prepare`` splits there),
because these sentences can't be found again in the text that is said. The rules come from Port's PDF Reader.
"""

from __future__ import annotations

import re

from ..rules.replacements import apply_post_replacements
from ..validation import patterns as P
from .speech_prep import plain_forms, split_long, strip_tone_marks

VERSION = "as_written/1"
MAX_SHOWN = 340            # characters: what is said can be longer, and the voice takes 400
MANY_CITATIONS = 3         # in a chapter: then it is a paper. "(London, 1890)" once in a novel is part of the story

# ---- sentences ----
_END = re.compile(r"([.!?…](?:\s?[.!?…])*)[\"'”’)\]]*(?:\s+|$)")
_WORD_BEFORE = re.compile(r"([A-Za-z0-9.’']+)$")
_INITIALS = re.compile(r"(?:[a-z]\.)*[a-z]")
_NEVER_ENDS = frozenset("""mr mrs ms dr prof st jr sr hon capt gen col sgt lt messrs mme mlle vs al ibid cf viz approx ca
    esp repr ed eds trans e.g i.e""".split())
_ENDS_UNLESS_NUMBER = frozenset("""no nos p pp vol vols fig figs ch chs sec secs eq eqs pt pts bk bks art
    jan feb mar apr jun jul aug sep sept oct nov dec""".split())


def _ends_sentence(text: str, start: int, m: re.Match) -> bool:
    if text[start:m.start()].strip().isdigit():          # "1. The first point"
        return False
    after = text[m.end():].lstrip("\"'“‘([")[:1]
    if after.islower():                                  # '"Is it you?" she asked.'
        return False
    if m[1] != ".":
        return True
    before = _WORD_BEFORE.search(text[:m.start()])
    word = before[1].lower() if before else ""
    if word in _NEVER_ENDS or (_INITIALS.fullmatch(word) and word != "i"):       # "J. S. Mill", "W.E.B. Du Bois"
        return False
    return not (word in _ENDS_UNLESS_NUMBER and after.isdigit())


def split(text: str) -> list[str]:
    """Every character of the text is in one of the sentences, except spaces between them."""
    out, start = [], 0
    for m in _END.finditer(text):
        if _ends_sentence(text, start, m):
            out.append(text[start:m.end()].strip())
            start = m.end()
    out.append(text[start:].strip())
    return [piece for s in out if s for part in _shorter(s) for piece in split_long(part, MAX_SHOWN)]


def _shorter(sentence: str) -> list[str]:
    """A long sentence cut after a comma or the like, but not inside brackets: a citation would stay in halves."""
    if len(sentence) <= MAX_SHOWN:
        return [sentence]
    out, start, last, depth = [], 0, 0, 0
    for i, c in enumerate(sentence):
        depth = max(0, depth + (c in "([") - (c in ")]"))
        if c in ",;:—" and not depth and sentence[i + 1:i + 2].isspace():
            if i + 1 - start > MAX_SHOWN and last > start:
                out.append(sentence[start:last].strip())
                start = last
            last = i + 1
    if len(sentence) - start > MAX_SHOWN and last > start:
        out.append(sentence[start:last].strip())
        start = last
    return [*out, sentence[start:].strip()]


# ---- what is said ----
_YEAR = re.compile(r"\b(1[4-9]\d\d|20[0-4]\d)[a-z]?\b")
_BRACKETS = re.compile(r"\s*\(([^()]{0,300})\)")
_NUMBERED = re.compile(r"\s*\[\s*\d{1,3}(?:\s*[-,–]\s*\d{1,3})*\s*\]")
_IBID = re.compile(r"\s*\(\s*(?:ibid|op\.?\s*cit|loc\.?\s*cit)\b[^)]{0,30}\)", re.IGNORECASE)
_MONTHS = frozenset("january february march april may june july august september october november december".split())
_BETWEEN_NAMES = frozenset("""see also cf eg ie e g i and et al ed eds edn trans vol vols p pp ch chap chaps n nn f ff esp
    compare in of the on repr rev orig quoted cited above below passim sec secs no nos pt pts bk bks de van von der
    a b c d""".split())
_ADDRESS = re.compile(r"(?:https?://|www\.)\S+|\S+@\S+\.\w+")
_SAID: list[tuple[re.Pattern, str]] = [(re.compile(p), said) for p, said in (
    (r"\b[Ee]\.\s?g\.", "for example"), (r"\b[Ii]\.\s?e\.", "that is"), (r"\bet al\b\.?", "and others"), (r"\b[Cc]f\.", "compare"),
    (r"\betc\.", "et cetera"), (r"\bviz\.", "namely"), (r"\bvs\.", "versus"), (r"\bapprox\.", "approximately"),
    (r"\b[Pp]p\.\s*(?=\d)", "pages "), (r"\b[Pp]\.\s*(?=\d)", "page "), (r"\b[Cc]hs\.\s*(?=\d)", "chapters "),
    (r"\b[Cc]h\.\s*(?=\d)", "chapter "), (r"\b[Vv]ols\.\s*(?=\d)", "volumes "), (r"\b[Vv]ol\.\s*(?=\d)", "volume "),
    (r"\b[Nn]os\.\s*(?=\d)", "numbers "), (r"\b[Nn]o\.\s*(?=\d)", "number "), (r"\b[Ff]igs\.\s*(?=\d)", "figures "),
    (r"\b[Ff]ig\.\s*(?=\d)", "figure "), (r"\b[Ss]ecs\.\s*(?=\d)", "sections "), (r"\b[Ss]ec\.\s*(?=\d)", "section "),
    (r"\s*\.(?:\s\.)+", "…"), (r"§§?\s*", "section "), (r"(?<=\d)\s*–\s*(?=\d)", " to "))]
_SAID_IN_PAPERS = [(re.compile(p), said) for p, said in (
    (r"\bca\.", "circa"), (r"\besp\.", "especially"), (r"\beds\.", "editors"), (r"\bed\.", "edited by"),
    (r"\btrans\.", "translated by"), (r"\brepr\.", "reprinted"), (r"(?<=\d)-(?=\d)", " to "))]


def _is_citation(inner: str) -> bool:
    """"(Weber, 1958, pp. 261, 337)" is one; "(the war ended in 1945)" and "(June 1945)" are not."""
    words = re.findall(r"[^\W\d_]+", inner)
    return bool(_YEAR.search(inner)) and any(w[0].isupper() for w in words) \
        and all((w[0].isupper() and w.lower() not in _MONTHS) or w.lower() in _BETWEEN_NAMES for w in words)


def _without_citations(text: str) -> str:
    text = _BRACKETS.sub(lambda m: "" if _is_citation(m[1]) else m[0], text)
    return _IBID.sub("", _NUMBERED.sub("", text))


def is_paper(texts: list[str]) -> bool:
    found = 0
    for t in texts:
        found += len(_NUMBERED.findall(t)) + sum(_is_citation(inner) for inner in _BRACKETS.findall(t))
        if found >= MANY_CITATIONS:
            return True
    return False


def _tidy(text: str) -> str:
    text = re.sub(r"[(\[]\s*[)\]]", "", text)
    text = re.sub(r"[\[\]{}]", " ", text)
    return re.sub(r"\s+([,;:!?)]|\.(?!\w))", r"\1", " ".join(text.split())).lstrip(",;:) ")


def _say(sentence: str, rules: list[tuple[str, str]], paper: bool) -> str:
    text = P.IDEOGRAPH.sub("", sentence)               # quotations; counted by the validate gate
    if paper:
        text = _without_citations(text)
    text = apply_post_replacements(plain_forms(_ADDRESS.sub("", text)), rules)      # people's own fixes come first
    for pattern, said in _SAID + (_SAID_IN_PAPERS if paper else []):
        text = pattern.sub(said, text)
    text = _tidy(strip_tone_marks(text))
    return f"{text}." if text[-1:].isalnum() and re.search(r"[.!?][^\w\s]*$", sentence) else text        # "..., etc."


def sentences(blocks: list[tuple[str, str]], rules: list[tuple[str, str]]) -> list[tuple[str, list[tuple[str, str]]]]:
    """Per block: (as shown, as said). A sentence with nothing to say is shown with the one before it."""
    paper = is_paper([t for _, t in blocks])
    out = []
    for block_id, text in blocks:
        pairs: list[tuple[str, str]] = []
        waiting = ""
        for shown in split(text):
            said = _say(shown, rules, paper)
            if any(c.isalnum() for c in said):
                pairs.append((f"{waiting} {shown}".strip(), said))
                waiting = ""
            elif pairs:
                pairs[-1] = (f"{pairs[-1][0]} {shown}", pairs[-1][1])
            else:
                waiting = f"{waiting} {shown}".strip()
        out.append((block_id, pairs))
    return out


def speech(blocks: list[tuple[str, str]], rules: list[tuple[str, str]]) -> list[tuple[str, str]]:
    return [(b, "".join(f"{said}\n" for _, said in pairs)) for b, pairs in sentences(blocks, rules)]
