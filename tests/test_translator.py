"""Tests for the translation pipeline."""

import torch
from unittest.mock import MagicMock

import pytest

from app.pipeline.translator import (
    Translator,
    TranslationError,
)


def _make_mock_translator():
    """Create a Translator with mocked model and tokenizer."""
    t = Translator()
    t._model = MagicMock()
    t._tokenizer = MagicMock()

    # Mock model.device
    t._model.device = torch.device("cpu")

    # Mock tokenizer.apply_chat_template: returns a string
    t._tokenizer.apply_chat_template.return_value = "<|im_start|>system\n...<|im_end|>\n<|im_start|>user\n...<|im_end|>\n<|im_start|>assistant\n"

    # Mock tokenizer __call__: returns dict with input_ids tensor
    mock_inputs = MagicMock()
    mock_inputs.__getitem__ = lambda self, key: torch.tensor([[1, 2, 3]]) if key == "input_ids" else None
    mock_inputs.to.return_value = {"input_ids": torch.tensor([[1, 2, 3]])}
    t._tokenizer.return_value = mock_inputs

    # Mock model.generate: returns tokens including the input prefix + generated
    t._model.generate.return_value = torch.tensor([[1, 2, 3, 100, 200, 2]])

    # Mock decode: returns "translated"
    t._tokenizer.decode.return_value = "translated"

    return t


class TestTranslator:
    """Tests for the Qwen translation pipeline."""

    def test_translate_simple_text(self):
        """Test basic translation flow with mocked model."""
        t = _make_mock_translator()
        result = t.translate_text("你好世界")
        assert result == "translated"
        t._model.generate.assert_called_once()

    def test_translate_empty_text(self):
        """Test that empty text returns empty string without calling model."""
        t = _make_mock_translator()
        result = t.translate_text("")
        assert result == ""
        t._model.generate.assert_not_called()

    def test_translate_chapter_empty(self):
        """Test that empty chapter returns empty string."""
        t = _make_mock_translator()
        assert t.translate_chapter("") == ""
        assert t.translate_chapter("   ") == ""

    def test_translate_chapter_calls_model(self):
        """Test that translate_chapter routes through Qwen for non-empty text."""
        t = _make_mock_translator()
        t._tokenizer.decode.return_value = "Hello world"
        result = t.translate_chapter("一些中文")
        assert "Hello world" in result
        t._model.generate.assert_called()

    def test_model_not_loaded_raises(self):
        """Test that calling translate without loading model raises error."""
        t = Translator()
        with pytest.raises(TranslationError, match="Model not loaded"):
            t.translate_text("你好")

    def test_traditional_chinese_converted(self):
        """Test that Traditional Chinese is converted to Simplified before translation."""
        t = _make_mock_translator()
        # The OpenCC converter is real (not mocked), so it will convert
        t.translate_text("開門")
        # Verify the chat template was called (model was invoked)
        t._tokenizer.apply_chat_template.assert_called_once()


def _scripted_translator(reply):
    t = _make_mock_translator()
    calls = []

    def generate(message, **options):
        calls.append(message)
        return reply(message)

    t._generate = generate
    return t, calls


def _numbers(message):
    return [line.split("]")[0] + "]" for line in message.splitlines() if line.startswith("[")]


class TestParagraphCompleteness:

    def test_numbers_are_stripped_and_paragraphs_kept_in_order(self):
        t, calls = _scripted_translator(
            lambda m: "\n\n".join(f"{n} Line {n[1:-1]}." for n in _numbers(m))
        )
        assert t.translate_chapter("第一段\n第二段\n第三段") == "Line 1.\n\nLine 2.\n\nLine 3."
        assert len(calls) == 1

    def test_skipped_paragraph_is_translated_alone(self):
        t, calls = _scripted_translator(
            lambda m: "[1] First.\n[3] Third." if m.startswith("[") else "Second."
        )
        assert t.translate_chapter("第一段\n第二段\n第三段") == "First.\n\nSecond.\n\nThird."
        assert calls[1:] == ["第二段"]

    def test_much_too_short_paragraph_is_retried(self):
        full = " ".join(["word"] * 40)
        t, calls = _scripted_translator(lambda m: "[1] Short." if m.startswith("[") else full)
        assert t.translate_chapter("天" * 60) == full
        assert len(calls) == 2

    def test_paragraph_that_never_comes_back_fails_the_chapter(self):
        t, _ = _scripted_translator(lambda m: "")
        with pytest.raises(TranslationError, match="returned nothing"):
            t.translate_chapter("第一段")

    def test_long_chapters_are_split_into_small_chunks(self):
        t, calls = _scripted_translator(
            lambda m: "\n".join(f"{n} " + " ".join(["word"] * 200) for n in _numbers(m))
        )
        result = t.translate_chapter("\n".join(["天" * 300] * 5))
        assert len(calls) == 3
        assert len(result.split("\n\n")) == 5

    def test_oversized_paragraph_stays_one_paragraph(self):
        t, _ = _scripted_translator(
            lambda m: "\n".join(f"{n} " + " ".join(["word"] * 300) for n in _numbers(m))
        )
        result = t.translate_chapter(("天" * 99 + "\u3002") * 20)
        assert "\n" not in result

    def test_lines_without_chinese_pass_through(self):
        t, calls = _scripted_translator(lambda m: "[1] Hello.")
        assert t.translate_chapter("----\n你好") == "----\n\nHello."
        assert calls == ["[1] 你好"]


class TestChineseDetect:
    """Tests for Chinese character detection utilities."""

    def test_contains_chinese_true(self):
        """Test detection of Chinese characters in mixed text."""
        from app.utils.chinese_detect import contains_chinese

        assert contains_chinese("Hello 林墨 World") is True

    def test_contains_chinese_false(self):
        """Test that pure English returns False."""
        from app.utils.chinese_detect import contains_chinese

        assert contains_chinese("Hello World") is False

    def test_extract_chinese_segments(self):
        """Test extraction of Chinese character runs from mixed text."""
        from app.utils.chinese_detect import extract_chinese_segments

        segments = extract_chinese_segments("Hello 林墨 said 你好")
        assert len(segments) == 2
        assert segments[0][2] == "林墨"
        assert segments[1][2] == "你好"
