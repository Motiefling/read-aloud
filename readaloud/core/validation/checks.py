"""The validate stage's checks (proposal section 9.1), pure functions over block text.

Translation checks, per source block:
- ``missing``: no translation for the block (every source block must be covered);
- ``cjk``: Chinese characters or CJK punctuation left in the output;
- ``pinyin_mode``: the block came back as romanized Mandarin (tone-mark density);
- ``too_short``: under ``min_words_per_cjk`` words per Chinese character, for sources with at
  least ``min_cjk_for_short`` characters (Alan's completeness test);
- ``length_band``: English length outside ``length_band`` x the source length, for sources of
  ``length_band_min_source`` characters or more (catches content filed under the wrong number). For the lower
  limit a run of dots or dashes in the source counts once: "等等......" is a short line, not a long one;
- ``char_loop``: one character 30+ times in a row, or a short token 15+ times ("Liiii...");
- ``repeated``: one sentence three or more times inside the block;
- ``near_duplicate``: a long sentence shared with the neighbouring block (text a retry added twice),
  unless the two source blocks share a sentence just as closely.

Blocks with no Chinese characters (separators, "……") have nothing to translate and skip the
translation checks; the speech checks still see them.

Speech checks (what goes to TTS): ``cjk`` and ``tone_pinyin`` (any tone-marked word that isn't an
English loanword). An empty speech block is allowed: a speech rule may remove boilerplate on
purpose ("To be continued"); dropped content is caught by ``missing`` on the translation.
Nothing reaches TTS without passing these (CLAUDE.md invariant).
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from typing import Iterable, Mapping, Sequence

from . import patterns as P


@dataclass(frozen=True)
class ValidationConfig:
    min_words_per_cjk: float = 0.3
    min_cjk_for_short: int = 40
    length_band: tuple[float, float] = (1.2, 8.0)
    length_band_min_source: int = 10
    pinyin_mode_density: float = 0.01
    pinyin_mode_min_chars: int = 60
    near_duplicate_min_chars: int = 40
    near_duplicate_ratio: float = 0.9
    near_duplicate_source_ratio: float = 0.75
    near_duplicate_source_min_chars: int = 6
    near_duplicate_source_contained: float = 0.6
    near_duplicate_source_contained_min_chars: int = 8
    repeated_min_count: int = 3


@dataclass(frozen=True)
class Finding:
    block_id: str
    check: str
    detail: str = ""


@dataclass
class Report:
    findings: list[Finding] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.findings

    def failed_blocks(self) -> list[str]:
        seen: dict[str, None] = {}
        for f in self.findings:
            seen.setdefault(f.block_id, None)
        return list(seen)

    def by_check(self) -> dict[str, int]:
        return dict(Counter(f.check for f in self.findings))

    def as_dicts(self) -> list[dict]:
        return [{"block": f.block_id, "check": f.check, "detail": f.detail} for f in self.findings]


def _sentences(text: str) -> list[str]:
    return [s.strip() for s in P.SENTENCE_SPLIT.split(text) if s.strip()]


def _norm(s: str) -> str:
    return " ".join(s.lower().split())


def check_block(source: str, out: str | None, cfg: ValidationConfig = ValidationConfig()) -> list[tuple[str, str]]:
    """Problems with one block's translation, as (check, detail) pairs."""
    if out is None or not out.strip():
        return [("missing", "")]
    found: list[tuple[str, str]] = []
    n_cjk = P.cjk_count(out)
    if n_cjk:
        found.append(("cjk", f"{n_cjk} CJK characters"))
    if len(out) >= cfg.pinyin_mode_min_chars and P.tone_mark_density(out) > cfg.pinyin_mode_density:
        found.append(("pinyin_mode", f"tone-mark density {P.tone_mark_density(out):.1%}"))
    src_cjk = P.ideograph_count(source)
    words = len(out.split())
    if src_cjk >= cfg.min_cjk_for_short and words < src_cjk * cfg.min_words_per_cjk:
        found.append(("too_short", f"{words} words for {src_cjk} Chinese characters"))
    lo, hi = cfg.length_band
    if len(source) >= cfg.length_band_min_source:
        ratio = len(out) / len(source)
        said = len(P.FILLER_RUN.sub(r"\1", source))
        if ratio > hi or (said >= cfg.length_band_min_source and len(out) / said < lo):
            found.append(("length_band", f"{ratio:.1f}x the source length"))
    if P.CHAR_LOOP.search(out):
        found.append(("char_loop", P.CHAR_LOOP.search(out).group(0)[:40]))
    counts = Counter(_norm(s) for s in _sentences(out) if len(s) >= 12)
    rep = [s for s, c in counts.items() if c >= cfg.repeated_min_count]
    if rep:
        found.append(("repeated", rep[0][:60]))
    return found


def _shared_sentence(a: str, b: str, cfg: ValidationConfig) -> str | None:
    long_a = [_norm(s) for s in _sentences(a) if len(s) >= cfg.near_duplicate_min_chars]
    long_b = [_norm(s) for s in _sentences(b) if len(s) >= cfg.near_duplicate_min_chars]
    for x in long_a:
        for y in long_b:
            if x == y or SequenceMatcher(None, x, y, autojunk=False).ratio() >= cfg.near_duplicate_ratio:
                return x
    return None


def _source_repeats(a: str, b: str, cfg: ValidationConfig) -> bool:
    """Whether the source blocks say (nearly) the same thing themselves: a row of bids at an auction, or a line that is
    taken up again inside a longer one."""
    pairs = [(x, y, SequenceMatcher(None, x, y, autojunk=False))
             for x in P.SOURCE_SENTENCE.findall(a) for y in P.SOURCE_SENTENCE.findall(b)]
    return any(_alike(x, y, m, cfg) or _contained(x, y, m, cfg) for x, y, m in pairs)


def _alike(x: str, y: str, m: SequenceMatcher, cfg: ValidationConfig) -> bool:
    return min(len(x), len(y)) >= cfg.near_duplicate_source_min_chars and m.ratio() >= cfg.near_duplicate_source_ratio


def _contained(x: str, y: str, m: SequenceMatcher, cfg: ValidationConfig) -> bool:
    """Most of the shorter one is in the longer one. Single characters in common say nothing."""
    shorter = min(len(x), len(y))
    return (shorter >= cfg.near_duplicate_source_contained_min_chars
            and sum(k.size for k in m.get_matching_blocks() if k.size > 1) >= cfg.near_duplicate_source_contained * shorter)


def validate_translation(source: Sequence[tuple[str, str]], out: Mapping[str, str],
                         cfg: ValidationConfig = ValidationConfig()) -> Report:
    """``source``: (block id, text) in reading order; ``out``: block id -> translation."""
    rep = Report()
    source = [(bid, text) for bid, text in source if P.ideograph_count(text)]
    for bid, text in source:
        for check, detail in check_block(text, out.get(bid), cfg):
            rep.findings.append(Finding(bid, check, detail))
    for (prev, src_a), (cur, src_b) in zip(source, source[1:]):
        a, b = out.get(prev) or "", out.get(cur) or ""
        shared = _shared_sentence(a, b, cfg) if a and b else None
        if shared and not _source_repeats(src_a, src_b, cfg):
            rep.findings.append(Finding(prev, "near_duplicate", f"shared with {cur}: {shared[:50]}"))
            rep.findings.append(Finding(cur, "near_duplicate", f"shared with {prev}: {shared[:50]}"))
    return rep


def validate_speech(blocks: Iterable[tuple[str, str]]) -> Report:
    """The last gate before TTS."""
    rep = Report()
    for bid, text in blocks:
        if not text.strip():
            continue
        n = P.cjk_count(text)
        if n:
            rep.findings.append(Finding(bid, "cjk", f"{n} CJK characters"))
        words = P.tone_pinyin_words(text)
        if words:
            rep.findings.append(Finding(bid, "tone_pinyin", ", ".join(words[:5])))
    return rep
