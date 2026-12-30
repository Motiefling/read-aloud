"""The translate stage against a scripted fake engine (no GPU)."""

import re

from readaloud.core.ports.translation import EngineCapabilities, GenerationResult
from readaloud.core.stages.translate import TranslateParams, translate_section
from readaloud.core.stages.translate.chunking import parse_numbered, split_block

NUM = re.compile(r"^\[(\d+)\] (.*)$", re.M)


VOCAB = ("river mountain sword elder disciple palace thunder silent bright ancient whisper storm jade "
         "lantern courtyard bamboo crimson heaven sect master blade cloud moon shadow fire spring").split()


def english_for(src: str) -> str:
    """Plausible English for a Chinese line: ~3x its length, different words per source."""
    import random
    rnd = random.Random(src)
    words, text = [], ""
    while len(text) < max(30, len(src) * 3):
        words.append(rnd.choice(VOCAB))
        text = " ".join(words)
    return text.capitalize() + "."


class FakeEngine:
    id = "fake"

    def __init__(self, token_block=True, sabotage=None):
        self.capabilities = EngineCapabilities(supports_batching=True, supports_token_block=token_block, max_concurrency=8)
        self.sabotage = sabotage or (lambda msg, lines, temp, n: None)
        self.requests = []

    def version(self):
        return "test"

    def generate(self, requests):
        out = []
        for r in requests:
            msg = r.messages[-1]["content"]
            lines = NUM.findall(msg)
            self.requests.append((msg, r.temperature))
            forced = self.sabotage(msg, lines, r.temperature, len(self.requests))
            text = forced if forced is not None else "\n".join(f"[{n}] {english_for(t)}" for n, t in lines)
            out.append(GenerationResult(text=text, finish_reason="stop", output_tokens=len(text) // 4, seconds=0.1))
        return out


ZH = ["第一段：他走进了大殿，看到长老们正在议事。", "第二段：她冷冷地看了他一眼，没有说话。",
      "第三段：远处传来一阵钟声，众人纷纷抬头。", "第四段：叶默深吸一口气，向前迈出一步。"]
BLOCKS = [(f"s0001.b{i:04d}", t) for i, t in enumerate(ZH, 1)] + [("s0001.b0005", "***")]


def test_clean_run_one_batch_and_passthrough():
    eng = FakeEngine()
    out = translate_section(BLOCKS, eng, TranslateParams())
    assert out.report.ok and len(eng.requests) == 1
    assert [b for b, _ in out.blocks] == [b for b, _ in BLOCKS]
    assert out.blocks[-1] == ("s0001.b0005", "***")                 # no Chinese: passed through
    assert out.blocks[0][1] == english_for(ZH[0])
    assert out.stats["count"] == 1 and out.stats["retries"] == 0


def test_misnumbered_batch_is_resent_whole_and_smaller():
    def swap(msg, lines, temp, n):
        if n == 1:   # first call: answers shifted by one (content under the wrong number)
            return "\n".join(f"[{k}] {english_for(lines[k][1]) if k < len(lines) else ''}" for k in range(1, len(lines) + 2))
    eng = FakeEngine(sabotage=swap)
    out = translate_section(BLOCKS, eng, TranslateParams())
    assert out.report.ok
    assert [c["role"] for c in out.calls] == ["batch", "batch_resplit", "batch_resplit"]
    assert out.blocks[1][1] == english_for(ZH[1])


def test_a_leaking_block_is_retried_with_neighbours_and_only_its_answer_is_kept():
    def leak(msg, lines, temp, n):
        if n == 1:
            return "\n".join(f"[{k}] {english_for(t) + (' 叶默' if k == '3' else '')}" for k, t in lines)
    eng = FakeEngine(sabotage=leak)
    out = translate_section(BLOCKS, eng, TranslateParams())
    assert out.report.ok
    retry_msg, temp = eng.requests[1]
    assert temp == 0.3
    assert [t for _, t in NUM.findall(retry_msg)] == [ZH[1], ZH[2], ZH[3]]   # neighbour, itself, neighbour
    assert out.blocks[2][1] == english_for(ZH[2])
    assert [c["role"] for c in out.calls] == ["batch", "context_retry"]


def test_persistent_failure_is_reported_not_hidden():
    def always_leak(msg, lines, temp, n):
        return "\n".join(f"[{k}] {english_for(t)} 叶默" for k, t in lines)
    out = translate_section(BLOCKS, FakeEngine(sabotage=always_leak), TranslateParams(retry_temperatures=(0.3, 0.9)))
    assert not out.report.ok and "cjk" in out.report.by_check()
    assert [c["kwargs"]["temperature"] for c in out.calls if c["role"] == "context_retry"][-1] == 0.9
    assert any("still failing" in w for w in out.warnings)


def test_engine_without_token_block_degrades_with_a_warning():
    out = translate_section(BLOCKS, FakeEngine(token_block=False), TranslateParams(token_block=True))
    assert out.report.ok and any("no token block" in w for w in out.warnings)


def test_normalizer_runs_before_translation():
    eng = FakeEngine()
    translate_section([("b", "這是繁體字的段落，需要轉換。")], eng, normalize=lambda t: t.replace("這", "这"))
    assert "这是" in eng.requests[0][0]


def test_chunking_helpers():
    long = "他说。" * 400
    pieces = split_block(long, 800)
    assert all(len(p) <= 800 for p in pieces) and "".join(pieces) == long
    found, stray = parse_numbered("[1] a\n[2] b\n[2] again\n[9] x", 3)
    assert found == {1: "a", 2: "b"} and stray == [2, 9]
