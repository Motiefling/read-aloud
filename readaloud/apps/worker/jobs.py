"""One lease -> one result message, for each pool."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Callable

from ...contracts.v1 import (AlignmentSpan, Block, CallStats, EngineInfo, Lease, RenderResult, StageFailure,
                             TermGuess, TitlesResult, TranslateResult)
from ...core.ports.translation import EngineUnavailable, TranslationEngine
from ...core.ports.tts import TTSEngine
from ...core.stages import render as R
from ...core.stages.translate import TranslateParams, translate_section, translate_titles
from ...core.validation import ValidationConfig
from .rendering import render_section

log = logging.getLogger(__name__)


def params_from_config(config: dict, seed: int | None = None) -> TranslateParams:
    """The stage config snapshot the server sent with the lease (model profile + stage settings)."""
    model = config.get("model") or {}
    stage = config.get("translate_stage") or {}
    s = model.get("sampling") or {}
    return TranslateParams(template=model.get("prompt_template", "numbered_v1"), chunk_chars=model.get("chunk_chars", 800),
                           temperature=s.get("temperature", 0.3), top_p=s.get("top_p", 0.9), top_k=s.get("top_k", 20),
                           repetition_penalty=s.get("repetition_penalty", 1.15), max_tokens=s.get("max_new_tokens", 4096),
                           token_block=(model.get("token_block") or {}).get("cjk", True),
                           retry_temperatures=tuple(stage.get("retry_temperatures", (0.3, 0.9))), log_guesses=stage.get("log_guesses", True), seed=seed)


def translate_job(lease: Lease, engine: TranslationEngine, vcfg: ValidationConfig,
                  normalize: Callable[[str], str] | None):
    blocks = [(b.id, b.text) for b in lease.input.blocks]
    try:
        out = translate_section(blocks, engine, params_from_config(lease.config), vcfg, normalize=normalize,
                                glossary=[(t.source, t.target) for t in lease.input.glossary])
    except EngineUnavailable as e:
        return StageFailure(lease_id=lease.lease_id, kind="retryable", message=f"engine unavailable: {e}")
    except Exception as e:
        log.exception("translate failed for %s", lease.section_id)
        return StageFailure(lease_id=lease.lease_id, kind="retryable", message=f"{type(e).__name__}: {e}")
    st = out.stats
    return TranslateResult(lease_id=lease.lease_id, blocks=[Block(id=b, text=t) for b, t in out.blocks],
                           calls=CallStats(count=st["count"], retries=st["retries"], tokens=st["tokens"], seconds=st["seconds"]),
                           engine=EngineInfo(id=engine.id, version=engine.version()), warnings=out.warnings[:20],
                           guesses=[TermGuess(source=g.source, times=g.times, context=g.context, english=g.english, original=g.original) for g in out.guesses])


def titles_job(lease: Lease, engine: TranslationEngine, normalize: Callable[[str], str] | None):
    try:
        done = translate_titles([(t.id, t.text) for t in lease.input.titles if t.text], engine, params_from_config(lease.config),
                                normalize=normalize,
                                glossary={id: [(t.source, t.target) for t in terms] for id, terms in lease.input.glossary.items()})
    except Exception as e:                       # the server finds these titles again by itself
        log.warning("titles failed: %s: %s", type(e).__name__, e)
        return StageFailure(lease_id=lease.lease_id, kind="retryable", message=f"{type(e).__name__}: {e}")
    return TitlesResult(lease_id=lease.lease_id, titles=[Block(id=i, text=t) for i, t in done.items()],
                        engine=EngineInfo(id=engine.id, version=engine.version()))


def render_job(lease: Lease, engine: TTSEngine, data_dir: Path, *, sentence_gap_s: float, block_gap_s: float):
    inp = lease.input
    try:
        preset = inp.preset.to_model()
        r = render_section(engine, preset, [(s.block_id, s.index, s.text) for s in inp.sentences], data_dir=data_dir,
                           work_id=lease.work_id, section_id=lease.section_id, preset_hash=inp.render_key,
                           sentence_gap_s=sentence_gap_s, block_gap_s=block_gap_s)
    except Exception as e:
        log.exception("render failed for %s", lease.section_id)
        return StageFailure(lease_id=lease.lease_id, kind="retryable", message=f"{type(e).__name__}: {e}")
    if r.problems:
        return StageFailure(lease_id=lease.lease_id, kind="permanent", message="alignment: " + "; ".join(r.problems[:3]))
    return RenderResult(lease_id=lease.lease_id, audio_key=r.audio_key, duration_s=r.duration_s, bytes=r.bytes,
                        alignment=[AlignmentSpan(block_id=b.block_id, start_s=b.start_s, end_s=b.end_s)
                                   for b in R.block_spans(r.spans)])
