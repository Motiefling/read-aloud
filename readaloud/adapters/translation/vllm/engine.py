"""``TranslationEngine`` over vLLM's OpenAI-compatible API (localhost only).

``generate`` sends all requests at once (up to ``max_concurrency`` in flight) and returns
results in order. The CJK token block is a per-request flag read by the logits-processor
plugin (``plugin/cjk_block.py``) the server was started with.
"""

from __future__ import annotations

import asyncio
import time

import httpx

from ....core.ports.translation import EngineCapabilities, EngineUnavailable, GenerationRequest, GenerationResult
from .forced import TOP_LOGPROBS, forced_choices


class VllmEngine:
    id = "vllm"

    def __init__(self, base_url: str, *, model_name: str = "readaloud", max_concurrency: int = 32,
                 token_block_loaded: bool = True, timeout_s: float = 600.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.model_name = model_name
        self.timeout_s = timeout_s
        self.capabilities = EngineCapabilities(supports_batching=True, supports_token_block=token_block_loaded,
                                               reports_forced_choices=token_block_loaded,
                                               max_concurrency=max_concurrency)

    def version(self) -> str:
        try:
            return "vllm " + httpx.get(self.base_url + "/version", timeout=5).json().get("version", "?")
        except Exception:
            return "vllm ?"

    def _body(self, r: GenerationRequest) -> dict:
        body = {"model": self.model_name, "messages": list(r.messages), "temperature": r.temperature,
                "top_p": r.top_p, "max_tokens": r.max_tokens, "repetition_penalty": r.repetition_penalty,
                "stream": False}
        if r.top_k is not None:
            body["top_k"] = r.top_k
        if r.seed is not None:
            body["seed"] = r.seed
        if r.token_block:
            if not self.capabilities.supports_token_block:
                raise ValueError("token block requested but the server has no token-block plugin")
            body["vllm_xargs"] = {"cjk_block": 1}
            if r.report_forced:
                body |= {"logprobs": True, "top_logprobs": TOP_LOGPROBS}
        return body

    async def _run(self, requests: list[GenerationRequest]) -> list[GenerationResult]:
        sem = asyncio.Semaphore(self.capabilities.max_concurrency)
        n = self.capabilities.max_concurrency + 4
        limits = httpx.Limits(max_connections=n, max_keepalive_connections=n)
        async with httpx.AsyncClient(base_url=self.base_url, limits=limits, timeout=self.timeout_s) as client:
            async def one(r: GenerationRequest) -> GenerationResult:
                async with sem:
                    t0 = time.perf_counter()
                    try:
                        resp = await client.post("/v1/chat/completions", json=self._body(r))
                    except httpx.TransportError as e:
                        raise EngineUnavailable(f"vLLM not reachable at {self.base_url}: {e}") from e
                    if resp.status_code != 200:
                        raise EngineUnavailable(f"vLLM HTTP {resp.status_code}: {resp.text[:300]}")
                    data = resp.json()
                    choice = data["choices"][0]
                    text = (choice["message"]["content"] or "").strip()
                    return GenerationResult(text=text, forced=forced_choices(choice, text),
                                            finish_reason=choice.get("finish_reason"),
                                            output_tokens=(data.get("usage") or {}).get("completion_tokens", 0),
                                            seconds=time.perf_counter() - t0)
            return list(await asyncio.gather(*(one(r) for r in requests)))

    def generate(self, requests: list[GenerationRequest]) -> list[GenerationResult]:
        if not requests:
            return []
        return asyncio.run(self._run(requests))
