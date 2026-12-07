"""
Translation pipeline using Qwen 2.5 7B Instruct via HuggingFace Transformers.

Translates Chinese text to English using a chat-based LLM approach.
Traditional Chinese is automatically converted to Simplified via OpenCC
before translation.

User-managed find/replace rules are applied around this pipeline (pre-rules
on the Chinese before Qwen, post-rules on the English before Kokoro).  See
``app/utils/replacements.py``.  Any Chinese characters Qwen leaves behind
get one more pass through Opus-MT as a safety net.
"""

import logging
import re

import torch
from opencc import OpenCC
from transformers import AutoModelForCausalLM, AutoTokenizer, MarianMTModel, MarianTokenizer

from app.config import settings
from app.utils.chinese_detect import is_chinese_char, extract_chinese_segments

logger = logging.getLogger(__name__)

_MAX_CHUNK_CHARS = 800
_MIN_WORDS_PER_CHINESE_CHAR = 0.3
_SHORT_CHECK_MIN_CHARS = 40
_PINYIN_MIN_CHECK_LENGTH = 300

_NUMBER_MARKER_RE = re.compile(r"^[ \t]*[\[【][ \t]*(\d+)[ \t]*[\]】][ \t]*", re.MULTILINE)
_NUMBERING_RULE = (
    "\n- Each paragraph of the input starts with a number in square brackets, "
    "such as [1]. Start the translation of each paragraph with the same number. "
    "Keep every number, in order, and never merge or split paragraphs."
)

# Chinese sentence-ending punctuation used for splitting long paragraphs.
_SENTENCE_ENDINGS = re.compile(r'(?<=[。！？；…」』])')

# Opus-MT model for fallback translation of Chinese that Qwen misses
_OPUS_MT_MODEL_NAME = "Helsinki-NLP/opus-mt-zh-en"

# Pinyin tone-mark vowels.  If Qwen output is dense with these it has slipped
# into "romanize the chapter" mode instead of translating — see
# ``_is_pinyin_output``.
_PINYIN_DIACRITICS = "āēīōūǖáéíóúǘǎěǐǒǔǚàèìòùǜ"
_PINYIN_DIACRITIC_RE = re.compile(f"[{_PINYIN_DIACRITICS}]")
_PINYIN_DENSITY_THRESHOLD = 0.01  # >1% diacritics ⇒ treat as pinyin


def _pinyin_density(text: str) -> float:
    """Fraction of characters in ``text`` that are pinyin tone-mark vowels.

    Used to detect when Qwen has slipped into "romanize the chapter" mode
    instead of translating.  Real English narrative occasionally carries a
    diacritic (a romanized name, a borrowed word), so callers flag only when
    density crosses ``_PINYIN_DENSITY_THRESHOLD`` (~1%).
    """
    if not text:
        return 0.0
    return len(_PINYIN_DIACRITIC_RE.findall(text)) / len(text)


def _is_pinyin_output(text: str) -> bool:
    return len(text) >= _PINYIN_MIN_CHECK_LENGTH and _pinyin_density(text) > _PINYIN_DENSITY_THRESHOLD


def _number_paragraphs(paragraphs: list[str]) -> str:
    return "\n".join(f"[{number}] {paragraph}" for number, paragraph in enumerate(paragraphs, 1))


def _parse_numbered(output: str, count: int) -> dict[int, str]:
    parts = _NUMBER_MARKER_RE.split(output)
    found: dict[int, str] = {}
    for number, body in zip(parts[1::2], parts[2::2]):
        body = " ".join(line.strip() for line in body.splitlines() if line.strip())
        if 1 <= int(number) <= count and body:
            found.setdefault(int(number), body)
    return found


def _looks_incomplete(source: str, translation: str) -> bool:
    if not translation:
        return True
    chinese_chars = sum(1 for c in source if is_chinese_char(c))
    return (
        chinese_chars >= _SHORT_CHECK_MIN_CHARS
        and len(translation.split()) < chinese_chars * _MIN_WORDS_PER_CHINESE_CHAR
    )


def _batch_by_size(items: list[tuple[int, str]], max_chars: int) -> list[list[tuple[int, str]]]:
    batches: list[list[tuple[int, str]]] = []
    size = 0
    for item in items:
        if not batches or size + len(item[1]) > max_chars:
            batches.append([])
            size = 0
        batches[-1].append(item)
        size += len(item[1])
    return batches


def _split_long_paragraph(text: str, max_chars: int) -> list[str]:
    """Split a long paragraph into pieces on Chinese sentence boundaries.

    Tries sentence-ending punctuation first. Falls back to splitting on
    any Chinese punctuation, and ultimately on a hard character limit.
    """
    if len(text) <= max_chars:
        return [text]

    # Split on sentence-ending punctuation
    sentences = _SENTENCE_ENDINGS.split(text)
    # Filter empty strings from the split
    sentences = [s for s in sentences if s.strip()]

    if len(sentences) <= 1:
        # No sentence boundaries found — hard split at max_chars
        pieces = []
        for i in range(0, len(text), max_chars):
            pieces.append(text[i:i + max_chars])
        return pieces

    # Recombine sentences into chunks that fit within max_chars
    pieces = []
    current = ""
    for sentence in sentences:
        if current and len(current) + len(sentence) > max_chars:
            pieces.append(current)
            current = sentence
        else:
            current += sentence
    if current:
        pieces.append(current)

    return pieces


class TranslationError(Exception):
    """Raised when translation fails."""


class Translator:
    """Handles Chinese-to-English translation using Qwen 2.5 7B Instruct."""

    def __init__(self, config=None):
        if config is None:
            config = settings.translation
        self.config = config
        self._model = None
        self._tokenizer = None
        self._cc = OpenCC("t2s")  # Traditional -> Simplified converter

    def load_model(self):
        """Load the Qwen model and tokenizer."""
        logger.info("Loading translation model: %s", self.config.model_path)
        try:
            self._tokenizer = AutoTokenizer.from_pretrained(
                self.config.model_path,
                trust_remote_code=True,
            )
            self._model = AutoModelForCausalLM.from_pretrained(
                self.config.model_path,
                dtype=torch.bfloat16,
                trust_remote_code=True,
            )
            if self.config.device != "cpu":
                self._model = self._model.to(self.config.device)
            self._model.eval()

            logger.info(
                "Translation model loaded successfully on %s", self.config.device
            )
        except RuntimeError as e:
            raise TranslationError(f"Failed to load translation model: {e}") from e
        except OSError as e:
            raise TranslationError(
                f"Model not found: '{self.config.model_path}': {e}"
            ) from e

    def _generate(
        self,
        user_message: str,
        *,
        temperature: float | None = None,
        system_prompt: str | None = None,
    ) -> str:
        """Run a single chat completion with the system prompt and user message."""
        import time

        temp: float = self.config.temperature if temperature is None else temperature

        messages = [
            {"role": "system", "content": system_prompt or self.config.system_prompt},
            {"role": "user", "content": user_message},
        ]
        text = self._tokenizer.apply_chat_template(
            messages, tokenize=False, add_generation_prompt=True
        )
        inputs = self._tokenizer(text, return_tensors="pt").to(self._model.device)
        input_len = inputs["input_ids"].shape[1]

        logger.info("Translating %d chars (%d input tokens)...", len(user_message), input_len)
        start = time.time()

        with torch.no_grad():
            outputs = self._model.generate(
                **inputs,
                max_new_tokens=self.config.max_new_tokens,
                temperature=temp,
                do_sample=temp > 0,
                top_p=0.9,
                repetition_penalty=1.05,
            )

        output_tokens = outputs[0].shape[0] - input_len
        elapsed = time.time() - start
        logger.info(
            "Translation done: %d output tokens in %.1fs (%.0f tok/s)",
            output_tokens, elapsed, output_tokens / elapsed if elapsed > 0 else 0,
        )
        if output_tokens >= self.config.max_new_tokens:
            logger.warning(
                "Translation hit the %d token limit and was cut off",
                self.config.max_new_tokens,
            )

        # Decode only the newly generated tokens
        result = self._tokenizer.decode(
            outputs[0][input_len:], skip_special_tokens=True
        ).strip()

        return result

    def translate_text(self, text: str) -> str:
        """Translate a single text segment from Chinese to English."""
        if self._model is None or self._tokenizer is None:
            raise TranslationError("Model not loaded. Call load_model() first.")

        if not text.strip():
            return ""

        simplified = self._cc.convert(text)

        try:
            return self._generate(simplified)
        except RuntimeError as e:
            raise TranslationError(f"Translation inference failed: {e}") from e

    def translate_title(self, title: str) -> str:
        """Translate a chapter title (short text, title-specific prompt)."""
        if not title or not title.strip():
            return title or ""
        logger.info("Translating title: %s", title[:60])
        translated = self._generate_title(title)
        logger.info("Title translated: %s", translated[:60])
        return translated

    def _generate_title(self, title: str) -> str:
        """Translate a short title using a title-specific prompt and limited tokens."""
        import time

        system_prompt = (
            "You are a translator. Translate the given Chinese chapter title "
            "into English. Output ONLY the translated title, nothing else. "
            "Keep it concise. Preserve names in pinyin."
        )
        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": title},
        ]
        text = self._tokenizer.apply_chat_template(
            messages, tokenize=False, add_generation_prompt=True
        )
        inputs = self._tokenizer(text, return_tensors="pt").to(self._model.device)
        input_len = inputs["input_ids"].shape[1]

        start = time.time()
        with torch.no_grad():
            outputs = self._model.generate(
                **inputs,
                max_new_tokens=64,
                temperature=0.1,
                do_sample=True,
                top_p=0.9,
            )
        elapsed = time.time() - start
        logger.info("Title translation done in %.1fs", elapsed)

        result = self._tokenizer.decode(
            outputs[0][input_len:], skip_special_tokens=True
        ).strip()
        # Take only the first line in case the model added extras
        result = result.split("\n")[0].strip()
        return result

    def translate_chapter(self, chinese_text: str) -> str:
        """
        Translate an entire chapter's text.

        Paragraphs are sent in small numbered batches, and any paragraph that
        comes back missing or far too short is translated again on its own.

        Steps:
        1. Convert Traditional -> Simplified Chinese
        2. Translate in batches, checking every paragraph came back
        3. Run Opus-MT fallback on any Chinese characters Qwen left behind

        Pre-translation user rules should be applied to ``chinese_text`` by
        the caller; post-translation user rules are applied later (between
        this function and TTS).
        """
        if not chinese_text or not chinese_text.strip():
            return ""

        if self._model is None or self._tokenizer is None:
            raise TranslationError("Model not loaded. Call load_model() first.")

        simplified = self._cc.convert(chinese_text)

        try:
            full_translation = self._translate_paragraphs(simplified)
        except RuntimeError as e:
            raise TranslationError(f"Translation inference failed: {e}") from e

        remaining_chinese = sum(1 for c in full_translation if is_chinese_char(c))
        if remaining_chinese > 0:
            logger.info(
                "Chapter still has %d Chinese chars after Qwen — running Opus-MT fallback",
                remaining_chinese,
            )
            full_translation = fallback_translate_chinese(full_translation)

        return full_translation

    def _translate_paragraphs(self, text: str) -> str:
        paragraphs = [line.strip() for line in text.split("\n") if line.strip()]
        results: list[list[str]] = [[] for _ in paragraphs]
        pieces: list[tuple[int, str]] = []
        for index, paragraph in enumerate(paragraphs):
            if any(is_chinese_char(c) for c in paragraph):
                pieces.extend(
                    (index, piece) for piece in _split_long_paragraph(paragraph, _MAX_CHUNK_CHARS)
                )
            else:
                results[index].append(paragraph)

        batches = _batch_by_size(pieces, _MAX_CHUNK_CHARS)
        logger.info(
            "Translating chapter: %d chars, %d paragraphs in %d chunk(s)",
            len(text), len(paragraphs), len(batches),
        )
        for chunk_number, batch in enumerate(batches, 1):
            translations = self._translate_batch([piece for _, piece in batch], chunk_number)
            for (index, _), translation in zip(batch, translations):
                results[index].append(translation)

        return "\n\n".join(" ".join(parts) for parts in results)

    def _translate_batch(self, paragraphs: list[str], chunk_number: int) -> list[str]:
        output = self._generate_checked(
            _number_paragraphs(paragraphs),
            chunk_number,
            self.config.system_prompt + _NUMBERING_RULE,
        )
        found = _parse_numbered(output, len(paragraphs))
        translations = []
        for number, paragraph in enumerate(paragraphs, 1):
            translation = found.get(number, "")
            if _looks_incomplete(paragraph, translation):
                logger.warning(
                    "Chunk %d paragraph %d is %s, translating it alone: %r",
                    chunk_number, number,
                    "too short" if translation else "missing",
                    paragraph[:80],
                )
                translation = self._retry_paragraph(paragraph, translation)
            translations.append(translation)
        return translations

    def _retry_paragraph(self, paragraph: str, best: str) -> str:
        for temperature in (None, 0.9):
            if not _looks_incomplete(paragraph, best):
                break
            candidate = _NUMBER_MARKER_RE.sub("", self._generate(paragraph, temperature=temperature)).strip()
            if not _is_pinyin_output(candidate):
                best = max(best, candidate, key=len)
        if not best:
            raise TranslationError(f"Qwen returned nothing for a paragraph: {paragraph[:80]!r}")
        return best

    def _generate_checked(self, message: str, chunk_number: int, system_prompt: str) -> str:
        translated = self._generate(message, system_prompt=system_prompt)
        if not _is_pinyin_output(translated):
            return translated
        density = _pinyin_density(translated)
        logger.warning(
            "PINYIN DETECTED on chunk %d: %.2f%% diacritic density "
            "(threshold %.2f%%, len=%d). Retrying at temperature=0.9. "
            "Snippet: %r",
            chunk_number,
            density * 100,
            _PINYIN_DENSITY_THRESHOLD * 100,
            len(translated),
            translated[:200],
        )
        translated = self._generate(message, temperature=0.9, system_prompt=system_prompt)
        retry_density = _pinyin_density(translated)
        if _is_pinyin_output(translated):
            logger.error(
                "PINYIN RETRY FAILED on chunk %d: %.2f%% diacritic "
                "density on second attempt. Snippet: %r",
                chunk_number,
                retry_density * 100,
                translated[:200],
            )
            raise TranslationError(
                f"Qwen produced pinyin instead of English on chunk "
                f"{chunk_number} on both attempts (densities "
                f"{density:.1%} then {retry_density:.1%})."
            )
        logger.info(
            "PINYIN RETRY OK on chunk %d: density dropped to %.2f%%",
            chunk_number, retry_density * 100,
        )
        return translated


# --------------- Module-level singleton ---------------

_translator_instance: "Translator | None" = None


def get_translator() -> Translator:
    """Get or create the module-level Translator singleton."""
    global _translator_instance
    if _translator_instance is None:
        translator = Translator()
        translator.load_model()
        _translator_instance = translator
    return _translator_instance


# --------------- Opus-MT fallback ---------------

_opus_model: "MarianMTModel | None" = None
_opus_tokenizer: "MarianTokenizer | None" = None


def _get_opus_mt():
    """Lazy-load the Opus-MT zh→en model (used only when Qwen leaks Chinese)."""
    global _opus_model, _opus_tokenizer
    if _opus_model is None:
        logger.info("Loading Opus-MT fallback model: %s", _OPUS_MT_MODEL_NAME)
        _opus_tokenizer = MarianTokenizer.from_pretrained(_OPUS_MT_MODEL_NAME)
        _opus_model = MarianMTModel.from_pretrained(_OPUS_MT_MODEL_NAME)
        _opus_model.eval()
        logger.info("Opus-MT fallback model loaded")
    return _opus_model, _opus_tokenizer


def fallback_translate_chinese(text: str) -> str:
    """
    Find runs of Chinese characters in text and translate them via Opus-MT.

    Operates on the Qwen output — finds contiguous Chinese segments,
    translates each one, and splices the English back into position.
    This is a safety net, not a primary translator.
    """
    segments = extract_chinese_segments(text)
    if not segments:
        return text

    model, tokenizer = _get_opus_mt()

    # Collect unique Chinese strings to translate (avoid duplicates)
    unique_chinese = list({seg[2] for seg in segments})
    logger.info(
        "Opus-MT fallback: translating %d unique Chinese segment(s)", len(unique_chinese)
    )

    translations = {}
    for zh_text in unique_chinese:
        inputs = tokenizer(zh_text, return_tensors="pt", padding=True, truncation=True)
        with torch.no_grad():
            output_ids = model.generate(**inputs, max_new_tokens=128, max_length=None)
        en_text = tokenizer.decode(output_ids[0], skip_special_tokens=True).strip()
        translations[zh_text] = en_text
        logger.debug("Opus-MT: '%s' → '%s'", zh_text, en_text)

    # Replace Chinese segments in reverse order to preserve positions
    result = text
    for start, end, zh_text in reversed(segments):
        result = result[:start] + translations[zh_text] + result[end:]

    return result
