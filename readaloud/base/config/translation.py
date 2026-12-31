"""Translation settings.

``TranslationSettings`` is the old app's section, unchanged. The new translate stage reads
``translate_stage`` (chunking, coverage checks, retries) and the model profile it names in
``translation_models`` (everything model-specific: id, quantization, prompt template,
sampling, token-block list, chunk size). Nothing outside a profile is tied to a model.
"""

from __future__ import annotations

from pydantic import BaseModel


class TranslationSettings(BaseModel):
    """Old app's ``translation`` section (HF reference translator)."""
    model_path: str = "Qwen/Qwen2.5-7B-Instruct"
    max_new_tokens: int = 4096
    temperature: float = 0.3
    device: str = "cuda"
    system_prompt: str | None = None   # None = the old app's built-in prompt


class Sampling(BaseModel):
    temperature: float = 0.3
    top_p: float = 0.9
    top_k: int | None = 20
    repetition_penalty: float = 1.15   # decision 10: 1.15, not 1.05
    max_new_tokens: int = 4096


class TokenBlock(BaseModel):
    """Tokens the engine may never emit. ``cjk`` blocks every vocabulary token containing
    a CJK character (needs an engine with ``supports_token_block``)."""
    cjk: bool = True
    extra: list[str] = []


class ModelProfile(BaseModel):
    engine: str                          # adapter id: 'vllm', 'hf'
    model_id: str
    quantization: str | None = None
    prompt_template: str = "numbered_v1"
    sampling: Sampling = Sampling()
    token_block: TokenBlock = TokenBlock()
    chunk_chars: int = 800               # Alan's numbered chunks: <= 800 characters per batch


class TranslateStageSettings(BaseModel):
    """How the translate stage uses whichever profile is active (decision 10: Alan's
    numbered chunks and retries, repetition penalty 1.15, CJK token block)."""
    model_profile: str = ""                  # key into translation_models; '' = not configured
    numbered_chunks: bool = True
    min_words_per_cjk: float = 0.3           # a block below this is "too short" ...
    min_cjk_for_length_check: int = 40       # ... when its source has at least this many CJK chars
    retry_temperatures: list[float] = [0.3, 0.9]   # per-block retries, in order
    rejoin_cut_paragraphs: bool = True       # put paragraphs cut in mid-sentence back together first (core/stages/rejoin.py)
    source_junk: list[str] = []              # regular expressions for the sites' ads and page navigation, left out
    cut_style_share: float = 0.25            # more unpunctuated endings than this share is the author's style, not cuts
    convert_traditional: bool = True         # OpenCC t2s before translating (funs.me serves Traditional)
