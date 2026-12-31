"""Character classes and text patterns the checks use. No project imports."""

from __future__ import annotations

import re

# CJK ideographs (the ranges app.utils.chinese_detect uses), CJK symbols and punctuation, and
# full-width forms. Kokoro reads none of these: they come out as silence (CLAUDE.md invariant).
CJK = re.compile(r"[㐀-䶿一-鿿豈-﫿\U00020000-\U0002a6df　-〿＀-￯]")
IDEOGRAPH = re.compile(r"[㐀-䶿一-鿿豈-﫿\U00020000-\U0002a6df]")

# Pinyin tone-mark vowels.
TONE_MARKS = "āēīōūǖáéíóúǘǎěǐǒǔǚàèìòùǜ"
TONE_MARK = re.compile(f"[{TONE_MARKS}]")
# A word with a tone mark that is not an English loanword (café, résumé, fiancée, cliché...).
_LOANWORDS = {"café", "cafés", "résumé", "résumés", "fiancé", "fiancée", "fiancés", "cliché", "clichés",
              "née", "protégé", "protégée", "touché", "saké", "sauté", "sautéed", "décor", "déjà", "à",
              "entrée", "exposé", "passé", "rosé", "soufflé", "naïve", "élan", "émigré", "attaché", "habitué"}
WORD = re.compile(r"[A-Za-z" + TONE_MARKS + r"ÀÁÂÄÈÉÊËÌÍÎÏÒÓÔÖÙÚÛÜüÿçñ']+")

# One character 30+ times in a row ("Liiiii..."), or one short token 15+ times in a row.
CHAR_LOOP = re.compile(r"(.)\1{29,}|\b(\w{1,6}[ ,.-]+)\2{14,}")

# A run of dots or dashes ("......", "……", "——"): one pause, however long it is drawn.
FILLER_RUN = re.compile(r"([.…·。\-—~～])\1+")
# A Chinese sentence without its end marks and quotes.
SOURCE_SENTENCE = re.compile(r"[^。！？!?…“”「」『』\s]+")

# English sentence ends, for the near-duplicate check.
SENTENCE_SPLIT = re.compile(r"(?<=[.!?…])[\"'”’)]*\s+")


def cjk_count(text: str) -> int:
    return len(CJK.findall(text))


def ideograph_count(text: str) -> int:
    return len(IDEOGRAPH.findall(text))


def tone_pinyin_words(text: str) -> list[str]:
    return [w for w in WORD.findall(text) if TONE_MARK.search(w) and w.lower() not in _LOANWORDS]


def tone_mark_density(text: str) -> float:
    """Fraction of characters that are tone-mark vowels (the old translator's pinyin-mode test)."""
    return len(TONE_MARK.findall(text)) / len(text) if text else 0.0
