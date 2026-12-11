"""Replay the real regression outputs through the validate checks (proposal 9.1).

Reads ``bench/results/regress/<run>/raw.json`` and the chapter sources in ``bench/chapters``
(both gitignored: novel text), so it skips when they aren't on this machine. Expectations come
from the baseline report (perf_regress_baseline.md, PERF_LOG 2026-12-10):
- Alan's translator (hf_waterlock), 207a117b_0699 seed 3456: one paragraph looping "Liiii...";
- waterlock: 66 paragraph pairs with implausible lengths (content under the wrong number), 3 of
  them a separator line with no Chinese;
- waterlock: near-duplicate sentences where a retried paragraph's text appears twice.
"""

import json
from pathlib import Path

import pytest

from readaloud.core.validation import validate_translation

ROOT = Path(__file__).resolve().parents[4]
RUN = ROOT / "bench" / "results" / "regress" / "hf_waterlock"
CHAPTERS = ROOT / "bench" / "chapters"
pytestmark = pytest.mark.skipif(not (RUN / "raw.json").exists() or not (CHAPTERS / "manifest.json").exists(),
                                reason="regression outputs not on this machine (gitignored)")


def _paras(text):
    return [p.strip() for p in text.split("\n") if p.strip()]


@pytest.fixture(scope="module")
def reports():
    raw = json.loads((RUN / "raw.json").read_text(encoding="utf-8"))
    manifest = json.loads((CHAPTERS / "manifest.json").read_text(encoding="utf-8"))
    sources = {e["key"]: (CHAPTERS / e["file"]).read_text(encoding="utf-8") for e in manifest}
    out = {}
    for key, seeds in raw["chapters"].items():
        src = _paras(sources[key])
        for seed, rec in seeds.items():
            if not rec["english"]:
                continue
            en = _paras(rec["english"])
            if len(en) != len(src):          # structure not kept: can't pair blocks
                continue
            ids = [f"b{i:04d}" for i in range(len(src))]
            out[(key, seed)] = validate_translation(list(zip(ids, src)), dict(zip(ids, en)))
    return out


def test_the_looping_paragraph_is_caught(reports):
    rep = reports[("207a117b_0699", "3456")]
    assert rep.by_check().get("char_loop", 0) >= 1


def test_misnumbered_content_is_caught(reports):
    total = sum(r.by_check().get("length_band", 0) for r in reports.values())
    # the baseline's 66 implausible pairs, minus 3 that are one no-Chinese separator line (one per
    # seed): nothing to translate, so the checks skip it
    assert total >= 63


def test_retry_duplicates_are_caught(reports):
    assert sum(r.by_check().get("near_duplicate", 0) for r in reports.values()) >= 2
