"""
Freeze the benchmark prompts into bench/chapters/prepared.json.

Fetches each novel's pre-translation rules from the server (read-only GET),
runs production chunking, and records input token counts so the vLLM
max-model-len can be sized. Run once; every config then reads the same file.

Usage (from the repo root):
    READ_ALOUD_CONFIG=config.worker.yaml python -m bench.prepare
"""

from __future__ import annotations

import json

from transformers import AutoTokenizer

from app.pipeline import api_client
from bench.common import MODEL_ID, PREPARED_FILE, messages_for, prepare_chapters


def main() -> None:
    prepared = prepare_chapters(lambda nid: api_client.get_replacements(nid, "pre"))
    tok = AutoTokenizer.from_pretrained(MODEL_ID)
    longest = 0
    for ch in prepared:
        counts = []
        for text in ch["chunks"]:
            ids = tok.apply_chat_template(messages_for(text), tokenize=True, add_generation_prompt=True)
            if isinstance(ids, dict) or hasattr(ids, "keys"):
                ids = ids["input_ids"]
            counts.append(len(ids))
        ch["chunk_input_tokens"] = counts
        longest = max(longest, *counts)
        print(f"{ch['key']}: {ch['zh_chars']} zh chars, {ch['mode']}, "
              f"{len(ch['chunks'])} chunk(s), input tokens {counts}, {ch['pre_rules']} pre rules")
    PREPARED_FILE.write_text(json.dumps(prepared, ensure_ascii=False, indent=2), encoding="utf-8")
    total = sum(len(c["chunks"]) for c in prepared)
    print(f"{total} chunks total; longest prompt {longest} tokens -> needs {longest + 4096} context")


if __name__ == "__main__":
    main()
