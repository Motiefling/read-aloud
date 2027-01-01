"""The translate stage: source blocks -> translated blocks, through any ``TranslationEngine``.

1. Blocks without Chinese pass through unchanged. The rest are cut into numbered batches of
   at most ``chunk_chars`` characters (Alan's chunks, ``chunking.py``); all batches go to the
   engine at once (vLLM runs them concurrently).
2. A **misnumbered batch** (numbers out of range or repeated, or two or more pieces with an
   implausible length) is re-sent whole, split in half, up to ``misnumber_splits`` times,
   rather than patched piece by piece (proposal 9.1, point 3).
3. Every block is checked with ``core.validation``. A failing block is re-sent **with its
   neighbours** as context (the last piece before it and the first after it, numbered with it),
   and only its own numbers are taken back: re-sending a block alone is what duplicated text in
   the waterlock runs. One round per ``retry_temperatures`` entry; a candidate replaces the
   current text only if it has fewer problems.
4. A block without the translation of one of its pinned terms is asked again once in the same way, and the answer is taken
   if it has more of them and no more problems. Short requests keep to the terms better: in a long one the repetition
   penalty wears down a term that occurs often.
5. What still fails is returned with the final report; the server's validate gate decides
   (back to translate, or failed after the attempt limit).

Pinned terms (``core/glossary.py``) that occur in a request's text are listed in front of it. ``guesses`` are the words the
model had to guess because of the token block: candidates for the glossary.

``calls`` records every request in the shape ``bench.regress`` analyses.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable, Iterable

from ...glossary import Term, missing_in, same_script, terms_in
from ...ports.translation import GenerationRequest, GenerationResult, TranslationEngine
from ...validation import Report, ValidationConfig, check_block, validate_translation
from ...validation.patterns import ideograph_count
from . import chunking as C
from . import prompts
from .guesses import Guesses, TermGuess


@dataclass(frozen=True)
class TranslateParams:
    template: str = "numbered_v1"
    chunk_chars: int = 800
    temperature: float = 0.3
    top_p: float = 1.0
    top_k: int | None = 20
    repetition_penalty: float = 1.15
    max_tokens: int = 4096
    token_block: bool = True
    retry_temperatures: tuple[float, ...] = (0.3, 0.9)
    misnumber_splits: int = 2
    log_guesses: bool = True
    seed: int | None = None


@dataclass
class Outcome:
    blocks: list[tuple[str, str]]                 # every block, in order
    report: Report
    calls: list[dict] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    guesses: list[TermGuess] = field(default_factory=list)

    @property
    def stats(self) -> dict:
        return {"count": len(self.calls), "retries": sum(c["role"] != "batch" for c in self.calls),
                "tokens": sum(c["output_tokens"] for c in self.calls),
                "seconds": round(sum(c["seconds"] for c in self.calls), 2)}


class _Run:
    def __init__(self, engine: TranslationEngine, p: TranslateParams, vcfg: ValidationConfig, terms: list[Term]):
        self.engine, self.p, self.vcfg, self.terms = engine, p, vcfg, terms
        self.calls: list[dict] = []
        self.warnings: list[str] = []
        self.block_token = p.token_block and engine.capabilities.supports_token_block
        self.report_forced = p.log_guesses and self.block_token and engine.capabilities.reports_forced_choices
        if p.token_block and not self.block_token:
            self.warnings.append(f"engine {engine.id} has no token block: leaks are caught by validation instead")

    def send(self, texts: list[list[str]], temperature: float, role: str) -> list[tuple[dict[int, str], list[int], GenerationResult]]:
        """One request per numbered batch, all at once. Returns (answers, stray numbers, the raw result) per batch."""
        if not texts:
            return []
        reqs = [GenerationRequest(messages=self._messages(t), temperature=temperature,
                                  top_p=self.p.top_p, top_k=self.p.top_k, repetition_penalty=self.p.repetition_penalty,
                                  max_tokens=self.p.max_tokens, seed=self.p.seed, token_block=self.block_token,
                                  report_forced=self.report_forced and role.startswith("batch"))
                for t in texts]
        t0 = time.perf_counter()
        results = self.engine.generate(reqs)
        wall = time.perf_counter() - t0
        out = []
        for t, req, res in zip(texts, reqs, results):
            self.calls.append({"message": C.number(t), "output": res.text, "role": role,
                               "kwargs": {"temperature": temperature, "kind": role},
                               "output_tokens": res.output_tokens, "hit_max_new_tokens": res.finish_reason == "length",
                               "seconds": round(res.seconds, 2), "batch_wall_s": round(wall, 2)})
            out.append((*C.parse_numbered(res.text, len(t)), res))
        return out

    def _messages(self, texts: list[str]) -> tuple[dict, ...]:
        listed = terms_in("\n".join(texts), self.terms)
        return prompts.messages(self.p.template, prompts.with_glossary(C.number(texts), listed))


def _bad_pieces(batch: list[C.Piece], found: dict[int, str], vcfg: ValidationConfig) -> int:
    bad = 0
    for n, piece in enumerate(batch, 1):
        problems = {c for c, _ in check_block(piece.text, found.get(n), vcfg)}
        bad += bool(problems & {"missing", "length_band", "too_short"})
    return bad


def translate_section(blocks: list[tuple[str, str]], engine: TranslationEngine, params: TranslateParams = TranslateParams(),
                      vcfg: ValidationConfig = ValidationConfig(), *,
                      normalize: Callable[[str], str] | None = None, glossary: Iterable[Term] = ()) -> Outcome:
    run = _Run(engine, params, vcfg, same_script(glossary, normalize))
    src = [(bid, normalize(t) if normalize else t) for bid, t in blocks]
    cjk = [(bid, t) for bid, t in src if ideograph_count(t)]
    pieces = C.pieces_of(cjk, params.chunk_chars)
    by_block: dict[str, list[C.Piece]] = {}
    for pc in pieces:
        by_block.setdefault(pc.block_id, []).append(pc)
    piece_out: dict[tuple[str, int], str] = {}
    guesses = Guesses("\n".join(t for _, t in cjk), run.terms)

    # 1-2. numbered batches; misnumbered ones re-sent whole, smaller
    pending = [(b, params.misnumber_splits) for b in C.batch_pieces(pieces, params.chunk_chars)]
    while pending:
        answers = run.send([[pc.text for pc in b] for b, _ in pending], params.temperature,
                           "batch" if not run.calls else "batch_resplit")
        nxt = []
        for (batch, splits), (found, stray, result) in zip(pending, answers):
            misnumbered = bool(stray) or (len(batch) > 1 and _bad_pieces(batch, found, vcfg) >= 2)
            if misnumbered and splits > 0 and len(batch) > 1:
                half = len(batch) // 2
                nxt += [(batch[:half], splits - 1), (batch[half:], splits - 1)]
                continue
            if misnumbered:
                run.warnings.append(f"batch starting {batch[0].block_id} still misnumbered after re-splitting")
            guesses.add(result.text, [pc.text for pc in batch], result.forced)
            for n, pc in enumerate(batch, 1):
                if n in found:
                    piece_out[(pc.block_id, pc.index)] = C.strip_markers(found[n])
        pending = nxt

    def block_text(bid: str) -> str | None:
        parts = [piece_out.get((bid, pc.index)) for pc in by_block[bid]]
        return None if any(p is None for p in parts) else " ".join(parts)

    out: dict[str, str | None] = {bid: block_text(bid) for bid, _ in cjk}
    report = validate_translation(cjk, out, vcfg)

    # 3. failing blocks re-sent with their neighbours, one round per retry temperature
    order = [bid for bid, _ in cjk]
    src_text = dict(cjk)

    def again(ids: list[str], temp: float, role: str, better: Callable[[str, str, str | None], bool]) -> None:
        batches, spans = [], []
        for bid in ids:
            i = order.index(bid)
            before = [by_block[order[i - 1]][-1].text] if i > 0 else []
            after = [by_block[order[i + 1]][0].text] if i + 1 < len(order) else []
            own = [pc.text for pc in by_block[bid]]
            batches.append(before + own + after)
            spans.append((bid, len(before) + 1, len(own)))
        for (bid, first, n_own), (found, *_) in zip(spans, run.send(batches, temp, role)):
            parts = [found.get(first + k) for k in range(n_own)]
            if any(p is None for p in parts):
                continue
            cand = " ".join(C.strip_markers(p) for p in parts)
            if better(src_text[bid], cand, out[bid]):
                out[bid] = cand

    def problems(source: str, text: str | None) -> int:
        return len(check_block(source, text, vcfg))

    for temp in params.retry_temperatures:
        failed = report.failed_blocks()
        if not failed:
            break
        again(failed, temp, "context_retry", lambda source, new, old: old is None or problems(source, new) < problems(source, old))
        report = validate_translation(cjk, out, vcfg)

    # 4. blocks without the translation of a pinned term, once
    unlike = [bid for bid in order if out[bid] and missing_in(out[bid], src_text[bid], run.terms)]
    if unlike:
        was, failed = dict(out), set(report.failed_blocks())
        again(unlike, params.temperature, "term_retry", lambda source, new, old: problems(source, new) <= problems(source, old)
              and missing_in(new, source, run.terms) < missing_in(old, source, run.terms))
        report = validate_translation(cjk, out, vcfg)
        worse = set(report.failed_blocks()) - failed          # next to the other paragraphs, e.g. the same text twice
        if worse:
            out.update({bid: was[bid] for bid in worse})
            report = validate_translation(cjk, out, vcfg)

    if not report.ok:
        run.warnings.append("blocks still failing validation: " + ", ".join(report.failed_blocks()[:10]))
    final = [(bid, (out.get(bid) or "") if bid in out else t) for bid, t in src]
    return Outcome(blocks=final, report=report, calls=run.calls, warnings=run.warnings, 
                   guesses=guesses.most_frequent([(t, n) for (_, t), (_, n) in zip(blocks, src)]))
