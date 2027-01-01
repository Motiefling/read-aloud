"""Regression configs: what to run and how.

Two kinds:

* ``translator``: run a translator's own ``translate_chapter`` end to end (its
  chunking, prompts, retries and sampling), via ``translator_run.py``. ``source``
  is ``"current"`` (this checkout's ``app/``) or a git commit, checked out into a
  temporary worktree and run unchanged.
* ``pipeline``: the new translate stage (``readaloud.core.stages.translate``) on the vLLM
  adapter, via ``pipeline_run.py``.
* ``chunks``: send production's chapter chunks (``bench/chapters/prepared.json``)
  straight to an engine with one of the run-2 benchmark configs. No retries.
"""

from __future__ import annotations

CONFIGS: dict[str, dict] = {
    "hf_bf16_prod": {
        "kind": "translator", "source": "current",
        "describe": "Production translator (current app/), HF Transformers bf16: whole chapter "
                    "in one pass up to 3,000 chars, else ~3,000-char chunks; repetition penalty "
                    "1.15 + no-repeat 6-gram; pinyin retry.",
    },
    "hf_waterlock": {
        "kind": "translator", "source": "97769de",
        "describe": "Alan's translator fix (origin/waterlock 97769de), HF Transformers bf16: "
                    "numbered 800-char chunks, missing/short paragraphs re-translated alone, "
                    "repetition penalty 1.05, no n-gram ban.",
    },
    "new_path": {
        "kind": "pipeline",
        "describe": "The new translate stage (phase 2a): vLLM AWQ, penalty 1.15, CJK token block, "
                    "Alan's numbered 800-char chunks, misnumbered batches re-sent smaller, failing "
                    "blocks re-sent with neighbours at 0.3 then 0.9; each seed's 10 chapters at once.",
    },
    "new_path_glossary": {
        "kind": "pipeline", "glossary": [
            ("元婴", "Nascent Soul"), ("梼杌", "Taowu"), ("张逸风", "Zhang Yifeng"), ("张大师", "Master Zhang"), ("风大师", "Master Feng")],
        "describe": "new_path with the glossary's first terms (DESIGN_LOG D53).",
    },
    "vllm_awq_pen_block": {
        "kind": "chunks", "run2_config": "vllm_awq_pen_block",
        "describe": "vLLM, AWQ int4, repetition penalty 1.15, CJK/pinyin token block; production "
                    "chunks sent as-is (no retries).",
    },
}

DEFAULT_SEEDS = (1234, 2345, 3456)
