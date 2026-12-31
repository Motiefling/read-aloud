"""Speech prep: translation blocks -> what Kokoro reads.

0. full-width forms to plain characters (NFKC: "－－－" -> "---"), then CJK punctuation and
   symbols dropped (Kokoro can't read them; they carry no words). Chinese characters are
   never dropped here: they fail the validate gate instead;
1. the speech-prep replacement rules (whole word, case-insensitive; ``core.rules``);
2. tone marks stripped from pinyin-looking words ("Lín Fēng" -> "Lin Feng"), so a romanized
   name the model kept never reaches TTS with tone marks (English loanwords like "café" stay);
3. sentences, split on sentence ends and kept under ``max_sentence_chars`` for Kokoro. A text that comes with
   one sentence per line, each ending in a newline (``as_written``), is split there instead.

Block ids are kept, so every sentence knows its block (the alignment file's key).
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

from ..rules.replacements import apply_post_replacements
from ..validation import patterns as P

VERSION = "speech_prep/1"


@dataclass(frozen=True)
class Sentence:
    block_id: str
    index: int          # position in the section
    text: str


_CJK_PUNCT = re.compile(r"[　-〿＀-￯]")


def plain_forms(text: str) -> str:
    t = "".join(unicodedata.normalize("NFKC", c) if "＀" <= c <= "￯" else c for c in text)
    return _CJK_PUNCT.sub("", t)


def strip_tone_marks(text: str) -> str:
    def fix(m: re.Match) -> str:
        w = m.group(0)
        if not P.TONE_MARK.search(w) or w.lower() in P._LOANWORDS:
            return w
        return "".join(c for c in unicodedata.normalize("NFD", w) if not unicodedata.combining(c))
    return P.WORD.sub(fix, text)


def split_long(sentence: str, limit: int) -> list[str]:
    if len(sentence) <= limit:
        return [sentence]
    out, cur = [], ""
    for part in re.split(r"(?<=[,;:—])\s+", sentence):
        if cur and len(cur) + 1 + len(part) > limit:
            out.append(cur)
            cur = part
        else:
            cur = f"{cur} {part}".strip()
    if cur:
        out.append(cur)
    final: list[str] = []
    for piece in out:                      # still too long: hard split on spaces
        while len(piece) > limit:
            cut = piece.rfind(" ", 0, limit)
            cut = cut if cut > 0 else limit
            final.append(piece[:cut].strip())
            piece = piece[cut:].strip()
        if piece:
            final.append(piece)
    return final


def prepare(blocks: list[tuple[str, str]], rules: list[tuple[str, str]], *,
            max_sentence_chars: int = 400) -> tuple[list[tuple[str, str]], list[Sentence]]:
    """(block id, translation) -> (speech blocks, sentences)."""
    speech: list[tuple[str, str]] = []
    sentences: list[Sentence] = []
    for bid, text in blocks:
        by_line = text.endswith("\n")
        t = strip_tone_marks(apply_post_replacements(plain_forms(text), rules)).strip()
        speech.append((bid, t))
        for s in (t.split("\n") if by_line else P.SENTENCE_SPLIT.split(t)):
            for piece in split_long(s.strip(), max_sentence_chars):
                if piece:
                    sentences.append(Sentence(bid, len(sentences), piece))
    return speech, sentences
