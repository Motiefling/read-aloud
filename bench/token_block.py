"""
Build the set of Qwen token ids that the CJK block forbids at sampling time.

Usage (from the repo root):
    python -m bench.token_block            # writes bench/results/blocked_tokens.json

A token is blocked if its raw bytes could put any of these into the output:

* a character ``app.utils.chinese_detect.is_chinese_char`` flags
* CJK punctuation/symbols (U+3000-U+303F) or full-width forms (U+FF00-U+FFEF)
* a pinyin tone-mark vowel (``_PINYIN_DIACRITICS`` from the translator)

Qwen uses byte-level BPE, so one character can be split across tokens. The
check works on each token's raw bytes, recovered through the GPT-2
byte-to-unicode table, not on its decoded string:

* complete characters inside the token are judged by code point;
* a token that *ends* in an unfinished multi-byte sequence is blocked when that
  sequence can only become a blocked character, or when the lead byte alone
  leaves the next token free to finish one. Every character needs its lead
  byte, so blocking those trailing fragments closes the byte-by-byte route.
  Tokens that start with bare continuation bytes stay allowed: they're also
  needed to finish ordinary characters such as curly quotes (E2 80 9C).

Lead-byte policy, for a token's trailing fragment:

    E3-E9        always blocked: every 3-byte character they start is in
                 U+3000-U+9FFF (CJK punctuation, kana, bopomofo, ideographs)
    EF           blocked: it starts U+F000-U+FFFF, which holds CJK compatibility
                 ideographs and full-width forms. English text loses only rare
                 presentation forms (e.g. the "fi" ligature)
    E2 BA..E2 BF blocked: CJK radicals and ideographic description characters
    F0           blocked when followed by A0-AF (ideograph Extension B and
                 later, U+20000-U+2FFFF); a bare trailing F0 is blocked too,
                 since it could still become one (this also blocks emoji)
    C3, C4, ...  never blocked: tone-mark vowels are 2-byte Latin letters, and
                 the lead byte is shared with é, ü and other loanword letters.
                 Whole tokens containing a tone-mark vowel are blocked instead.
"""

from __future__ import annotations

import json
from collections import Counter

from app.pipeline.translator import _PINYIN_DIACRITICS
from app.utils.chinese_detect import is_chinese_char
from bench.common import MODEL_ID, RESULTS_DIR

BLOCK_FILE = RESULTS_DIR / "blocked_tokens.json"
_PINYIN = set(_PINYIN_DIACRITICS)


def _bytes_to_unicode() -> dict[int, str]:
    # GPT-2's reversible byte <-> printable-unicode table, which Qwen2 uses
    bs = list(range(ord("!"), ord("~") + 1)) + list(range(ord("¡"), ord("¬") + 1)) \
        + list(range(ord("®"), ord("ÿ") + 1))
    cs = bs[:]
    n = 0
    for b in range(256):
        if b not in bs:
            bs.append(b)
            cs.append(256 + n)
            n += 1
    return dict(zip(bs, map(chr, cs)))


def blocked_char(ch: str) -> str | None:
    cp = ord(ch)
    if is_chinese_char(ch):
        return "cjk_ideograph"
    if 0x3000 <= cp <= 0x303F:
        return "cjk_punct"
    if 0xFF00 <= cp <= 0xFFEF:
        return "fullwidth"
    if ch in _PINYIN:
        return "pinyin_tone_vowel"
    return None


def _seq_len(lead: int) -> int:
    if lead < 0x80:
        return 1
    if 0xC0 <= lead < 0xE0:
        return 2
    if 0xE0 <= lead < 0xF0:
        return 3
    if 0xF0 <= lead < 0xF8:
        return 4
    return 0  # continuation byte or invalid


def classify(raw: bytes) -> str | None:
    """Reason a token with these raw bytes is blocked, or None if it's allowed."""
    i = 0
    n = len(raw)
    while i < n:
        b = raw[i]
        ln = _seq_len(b)
        if ln == 0:          # stray continuation byte (start of token): allowed
            i += 1
            continue
        if ln == 1:
            i += 1
            continue
        seq = raw[i:i + ln]
        if len(seq) == ln:   # complete character inside the token
            try:
                ch = seq.decode("utf-8")
            except UnicodeDecodeError:
                i += 1
                continue
            reason = blocked_char(ch)
            if reason:
                return reason
            # Any 3-byte char from E3-E9 is U+3000-U+9FFF: none belong in English
            if 0xE3 <= b <= 0xE9:
                return "cjk_range_char"
            i += ln
            continue
        # Trailing, unfinished sequence: this token ends mid-character
        if 0xE3 <= b <= 0xE9:
            return "fragment_lead_E3_E9"
        if b == 0xEF:
            return "fragment_lead_EF"
        if b == 0xE2 and len(seq) >= 2 and 0xBA <= seq[1] <= 0xBF:
            return "fragment_cjk_radicals"
        if b == 0xF0 and (len(seq) == 1 or 0xA0 <= seq[1] <= 0xAF):
            return "fragment_lead_F0"
        return None
    return None


def build(model_id: str = MODEL_ID) -> dict:
    from transformers import AutoTokenizer

    tok = AutoTokenizer.from_pretrained(model_id)
    byte_dec = {u: b for b, u in _bytes_to_unicode().items()}
    special = set(tok.all_special_ids) | set(tok.added_tokens_decoder)
    blocked: list[int] = []
    reasons: Counter = Counter()
    examples: dict[str, list[str]] = {}
    vocab = tok.get_vocab()
    for piece, tid in vocab.items():
        if tid in special:
            continue
        try:
            raw = bytes(byte_dec[c] for c in piece)
        except KeyError:
            continue
        reason = classify(raw)
        if reason:
            blocked.append(tid)
            reasons[reason] += 1
            ex = examples.setdefault(reason, [])
            if len(ex) < 6:
                ex.append(raw.decode("utf-8", errors="backslashreplace"))
    blocked.sort()
    return {
        "model": model_id,
        "vocab_size": len(vocab),
        "blocked_count": len(blocked),
        "by_reason": dict(reasons.most_common()),
        "examples": examples,
        "blocked_ids": blocked,
    }


def self_check(data: dict, model_id: str = MODEL_ID) -> dict:
    """Confirm ordinary English (incl. typography/loanwords) tokenizes with no blocked ids."""
    from transformers import AutoTokenizer

    tok = AutoTokenizer.from_pretrained(model_id)
    ids = set(data["blocked_ids"])
    must_pass = ("He said, “Don’t go — it’s late…” She smiled; the café’s naïve owner "
                 "waved. ‘Fine,’ he said – then left. 100% sure? Yes! (Probably.)")
    must_block = ["你好，世界。", "「」『』", "ＡＢＣ", "Wáng Lín", "nǐ hǎo"]
    hits = [tok.decode([t]) for t in tok(must_pass)["input_ids"] if t in ids]
    blocked_ok = {s: any(t in ids for t in tok(s)["input_ids"]) for s in must_block}
    return {"english_sample_blocked_tokens": hits, "cjk_samples_hit_block": blocked_ok}


def main() -> int:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    data = build()
    data["self_check"] = self_check(data)
    BLOCK_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"blocked {data['blocked_count']:,} of {data['vocab_size']:,} tokens -> {BLOCK_FILE}")
    print(json.dumps(data["by_reason"], indent=1))
    print(json.dumps(data["self_check"], ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
