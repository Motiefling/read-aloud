"""
vLLM (0.34, model runner V2) logits processor that forbids CJK / pinyin tokens.

Loaded inside the WSL vLLM server, not by the Windows bench process:

    PYTHONPATH=<repo>/bench/vllm_plugins CJK_BLOCK_FILE=<repo>/bench/results/blocked_tokens.json \
        vllm serve ... --logits-processors cjk_block:CJKBlockProcessor

The blocked id list is read once at start-up from ``CJK_BLOCK_FILE`` (built by
``python -m bench.token_block``) and kept on the GPU as a boolean vocab mask,
so requests don't carry tens of thousands of ids. A request opts in with
``"vllm_xargs": {"cjk_block": 1}``; others pass through untouched.

Kept free of repo imports: this file runs in the WSL venv.
"""

from __future__ import annotations

import json
import os

from vllm.v1.worker.gpu.sample.logits_processor.interface import LogitsProcessor


class CJKBlockProcessor(LogitsProcessor):
    def __init__(self, vllm_config, req_states):
        import numpy as np
        import torch

        with open(os.environ["CJK_BLOCK_FILE"], encoding="utf-8") as f:
            ids = json.load(f)["blocked_ids"]
        self._ids = torch.tensor(ids, dtype=torch.long, device=req_states.device)
        self._mask = None  # built lazily at the logits' (padded) vocab width
        self._enabled = np.zeros(req_states.max_num_reqs, dtype=bool)

    @classmethod
    def validate_params(cls, sampling_params) -> None:
        v = (sampling_params.extra_args or {}).get("cjk_block")
        if v not in (None, 0, 1, True, False):
            raise ValueError("cjk_block must be 0 or 1")

    def add_request(self, req_idx, sampling_params) -> bool:
        on = bool((sampling_params.extra_args or {}).get("cjk_block"))
        self._enabled[req_idx] = on
        return on

    def apply(self, logits, ctx):
        import torch

        rows = self._enabled[ctx.idx_mapping_np]
        if not rows.any():
            return logits
        if self._mask is None or self._mask.shape[0] != logits.shape[-1]:
            m = torch.zeros(logits.shape[-1], dtype=torch.bool, device=logits.device)
            m[self._ids[self._ids < logits.shape[-1]]] = True
            self._mask = m
        if rows.all() and logits.shape[0] == len(rows):
            logits.masked_fill_(self._mask, float("-inf"))
        else:
            enabled = torch.from_numpy(self._enabled).to(logits.device, non_blocking=True)
            row_on = enabled[ctx.expanded_idx_mapping.long()]
            logits.masked_fill_(row_on[:, None] & self._mask[None, :], float("-inf"))
        return logits
