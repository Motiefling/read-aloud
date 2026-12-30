"""
Inference back-ends for the benchmark.

* ``HFEngine``         - in-process HF Transformers, loaded exactly like production.
* ``LlamaCppServer``   - llama-server.exe (Windows CUDA build) on 127.0.0.1:8081.
* ``VllmServer``       - ``vllm serve`` inside WSL2 Ubuntu on localhost:18000.

Both servers are driven through one OpenAI-compatible streaming client
(``chat_stream``).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
from pathlib import Path

import httpx


def windows_to_wsl(path) -> str:
    """Turn a Windows path (C:\\x\\y) into its WSL form (/mnt/c/x/y) for commands run inside WSL."""
    p = Path(path)
    drive = p.drive.rstrip(":").lower()
    return f"/mnt/{drive}{p.as_posix()[len(p.drive):]}" if drive else p.as_posix()


LLAMA_DIR = Path(os.environ.get("BENCH_LLAMA_DIR", Path.home() / "AppData" / "Local" / "read-aloud-bench" / "llama.cpp"))
HF_CACHE_WIN = Path(os.environ.get("BENCH_HF_CACHE", Path.home() / ".cache" / "huggingface" / "hub"))
HF_CACHE_WSL = os.environ.get("BENCH_HF_CACHE_WSL") or windows_to_wsl(HF_CACHE_WIN)
WSL_DISTRO = "Ubuntu"
VLLM_VENV = "~/vllm-env"


# ---------------------------------------------------------------------------
# HF Transformers (in-process)
# ---------------------------------------------------------------------------

class HFEngine:
    kind = "hf"

    def __init__(self, model_id: str):
        self.model_id = model_id
        self.model = None
        self.tokenizer = None

    def load(self) -> dict:
        import torch
        from transformers import AutoModelForCausalLM, AutoTokenizer

        # Mirrors Translator.load_model()
        self.tokenizer = AutoTokenizer.from_pretrained(self.model_id, trust_remote_code=True)
        self.model = AutoModelForCausalLM.from_pretrained(
            self.model_id, dtype=torch.bfloat16, trust_remote_code=True,
        ).to("cuda")
        self.model.eval()
        torch.cuda.synchronize()
        return {"weights_mb": round(torch.cuda.memory_allocated() / 2**20)}

    def version(self) -> str:
        import torch
        import transformers
        return f"transformers {transformers.__version__}, torch {torch.__version__} (CUDA {torch.version.cuda})"

    def generate(self, messages: list[dict], sampling: dict, params: dict, seed: int) -> dict:
        import torch
        from transformers.generation.streamers import BaseStreamer

        class _Timing(BaseStreamer):
            def __init__(self):
                self.calls = 0
                self.first = None

            def put(self, value):
                self.calls += 1
                if self.calls == 2 and self.first is None:  # call 1 is the prompt
                    self.first = time.perf_counter()

            def end(self):
                pass

        text = self.tokenizer.apply_chat_template(messages, tokenize=False, add_generation_prompt=True)
        inputs = self.tokenizer(text, return_tensors="pt").to(self.model.device)
        input_len = inputs["input_ids"].shape[1]
        gen_kwargs = dict(
            max_new_tokens=sampling["max_new_tokens"],
            temperature=sampling["temperature"],
            do_sample=True,
            top_p=sampling["top_p"],
            top_k=sampling["top_k"],
            repetition_penalty=params["repetition_penalty"],
        )
        if params.get("no_repeat_ngram_size"):
            gen_kwargs["no_repeat_ngram_size"] = params["no_repeat_ngram_size"]
        streamer = _Timing()
        torch.manual_seed(seed)
        torch.cuda.synchronize()
        start = time.perf_counter()
        with torch.no_grad():
            out = self.model.generate(**inputs, **gen_kwargs, streamer=streamer)
        torch.cuda.synchronize()
        end = time.perf_counter()
        n_out = out[0].shape[0] - input_len
        result = self.tokenizer.decode(out[0][input_len:], skip_special_tokens=True).strip()
        ttft = (streamer.first - start) if streamer.first else None
        return _timing_record(result, input_len, n_out, start, end, ttft,
                              "length" if n_out >= sampling["max_new_tokens"] else "stop")

    def close(self) -> None:
        import gc
        import torch
        self.model = None
        gc.collect()
        torch.cuda.empty_cache()


def _timing_record(text, n_in, n_out, start, end, ttft, finish) -> dict:
    total = end - start
    decode = (total - ttft) if ttft is not None else None
    return {
        "text": text,
        "input_tokens": n_in,
        "output_tokens": n_out,
        "ttft_s": round(ttft, 3) if ttft is not None else None,
        "total_s": round(total, 3),
        "decode_tok_s": round((n_out - 1) / decode, 2) if decode and n_out > 1 else None,
        "finish_reason": finish,
    }


# ---------------------------------------------------------------------------
# OpenAI-compatible streaming client (shared by vLLM and llama.cpp)
# ---------------------------------------------------------------------------

async def chat_stream(client: httpx.AsyncClient, messages, sampling, extra_body, seed, count_tokens) -> dict:
    body = {
        "model": "bench",
        "messages": messages,
        "temperature": sampling["temperature"],
        "top_p": sampling["top_p"],
        "max_tokens": sampling["max_new_tokens"],
        "seed": seed,
        "stream": True,
        "stream_options": {"include_usage": True},
        **extra_body,
    }
    parts: list[str] = []
    usage = None
    finish = None
    ttft = None
    start = time.perf_counter()
    async with client.stream("POST", "/v1/chat/completions", json=body, timeout=None) as r:
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}: {(await r.aread())[:500]!r}")
        async for line in r.aiter_lines():
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                break
            obj = json.loads(data)
            if obj.get("usage"):
                usage = obj["usage"]
            for ch in obj.get("choices") or []:
                delta = (ch.get("delta") or {}).get("content")
                if delta:
                    if ttft is None:
                        ttft = time.perf_counter() - start
                    parts.append(delta)
                if ch.get("finish_reason"):
                    finish = ch["finish_reason"]
    end = time.perf_counter()
    text = "".join(parts).strip()
    n_out = (usage or {}).get("completion_tokens") or count_tokens(text)
    n_in = (usage or {}).get("prompt_tokens")
    return _timing_record(text, n_in, n_out, start, end, ttft, finish)


# ---------------------------------------------------------------------------
# Server launchers
# ---------------------------------------------------------------------------

class _Server:
    kind = "server"
    base_url = ""

    def __init__(self, log_path: Path):
        self.log_path = log_path
        self.proc: subprocess.Popen | None = None

    def wait_ready(self, timeout: float = 900) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc and self.proc.poll() is not None:
                raise RuntimeError(f"server exited with {self.proc.returncode}; see {self.log_path}")
            try:
                if httpx.get(self.base_url + "/health", timeout=5).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(1)
        raise TimeoutError(f"server not ready after {timeout}s; see {self.log_path}")

    def log_text(self) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""


class LlamaCppServer(_Server):
    base_url = "http://127.0.0.1:8081"

    def __init__(self, gguf_path: Path, log_path: Path, parallel: int = 32, ctx_per_slot: int = 7168):
        super().__init__(log_path)
        self.gguf_path = gguf_path
        self.parallel = parallel
        self.ctx_per_slot = ctx_per_slot

    def extra_body(self, params: dict) -> dict:
        return {"top_k": 20, "min_p": 0.0, "repeat_penalty": params["repetition_penalty"]}

    def start(self) -> None:
        cmd = [
            str(LLAMA_DIR / "llama-server.exe"),
            "-m", str(self.gguf_path),
            "-ngl", "999",
            "-c", str(self.parallel * self.ctx_per_slot),
            "-np", str(self.parallel),
            "-fa", "on",
            "--jinja",
            "--host", "127.0.0.1", "--port", "8081",
            "--no-webui",
        ]
        self.log = open(self.log_path, "w", encoding="utf-8")
        self.log.write(" ".join(cmd) + "\n\n")
        self.log.flush()
        self.proc = subprocess.Popen(cmd, stdout=self.log, stderr=subprocess.STDOUT)

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(30)
        self.log.close()

    def version(self) -> str:
        out = subprocess.run([str(LLAMA_DIR / "llama-server.exe"), "--version"],
                             capture_output=True, text=True).stderr + ""
        m = re.search(r"version: (.+)", out)
        return f"llama.cpp {m.group(1).strip() if m else '?'} (win-cuda-13.5 prebuilt)"

    def memory_breakdown(self) -> dict:
        # This build doesn't log buffer sizes at default verbosity, so derive
        # them: weights = GGUF split sizes; KV = n_ctx x 28 layers x (K+V) x
        # 4 KV heads x 128 dims x 2 bytes (f16), Qwen2.5-7B geometry.
        parts = sorted(self.gguf_path.parent.glob(self.gguf_path.name.replace("00001", "*")))
        weights = sum(p.stat().st_size for p in parts)
        kv = self.parallel * self.ctx_per_slot * 28 * 2 * 4 * 128 * 2
        return {"weights_mb": round(weights / 2**20), "kv_cache_mb": round(kv / 2**20)}


class VllmServer(_Server):
    # Not 8000: another Windows app may own 127.0.0.1:8000 and would shadow
    # WSL's localhost forwarding.
    base_url = "http://127.0.0.1:18000"

    def __init__(self, model: str, log_path: Path, extra_args: list[str] | None = None,
                 gpu_util: float = 0.6, max_model_len: int = 8192, env: dict | None = None,
                 host: str = "127.0.0.1"):
        super().__init__(log_path)
        # Localhost only (CLAUDE.md invariant): WSL forwards it to Windows' 127.0.0.1.
        self.host = host
        self.env = env or {}
        self.model = model
        self.extra_args = extra_args or []
        self.gpu_util = gpu_util
        self.max_model_len = max_model_len

    def extra_body(self, params: dict) -> dict:
        return {"top_k": 20, "min_p": 0.0, "repetition_penalty": params["repetition_penalty"]}

    def _wsl(self, script: str, **kw) -> subprocess.CompletedProcess | subprocess.Popen:
        return ["wsl.exe", "-d", WSL_DISTRO, "--", "bash", "-lc", script]

    def start(self) -> None:
        args = " ".join([
            self.model,
            "--served-model-name", "bench",
            "--host", self.host, "--port", "18000",
            "--gpu-memory-utilization", str(self.gpu_util),
            "--max-model-len", str(self.max_model_len),
            "--generation-config", "vllm",
            "--seed", "1234",
            *self.extra_args,
        ])
        script = (
            f"source {VLLM_VENV}/bin/activate && "
            f"export HF_HUB_CACHE={HF_CACHE_WSL} HF_HUB_OFFLINE=1 "
            + "".join(f" {k}={v}" for k, v in self.env.items()) + " && "
            f"exec vllm serve {args}"
        )
        self.log = open(self.log_path, "w", encoding="utf-8")
        self.log.write(script + "\n\n")
        self.log.flush()
        self.proc = subprocess.Popen(self._wsl(script), stdout=self.log, stderr=subprocess.STDOUT)

    def stop(self) -> None:
        # "[v]llm" so pkill can't match the bash running this command
        subprocess.run(self._wsl("pkill -INT -f '[v]llm serve' ; sleep 10 ; pkill -9 -f '[v]llm' ; true"),
                       capture_output=True, timeout=120)
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.log.close()

    def version(self) -> str:
        try:
            v = httpx.get(self.base_url + "/version", timeout=5).json().get("version")
        except Exception:
            v = "?"
        return f"vLLM {v} (WSL2 Ubuntu, weights read from Windows HF cache via /mnt/c)"

    def memory_breakdown(self) -> dict:
        log = self.log_text()
        out = {}
        m = re.findall(r"Model loading took ([\d.]+) ?GiB", log)
        if m:
            out["weights_mb"] = round(float(m[-1]) * 1024)
        m = re.findall(r"Available KV cache memory: ([\d.]+) ?GiB", log)
        if m:
            out["kv_cache_mb"] = round(float(m[-1]) * 1024)
        return out


def gguf_path(quant: str) -> Path:
    snaps = HF_CACHE_WIN / "models--Qwen--Qwen2.5-7B-Instruct-GGUF" / "snapshots"
    for snap in snaps.iterdir():
        p = snap / f"qwen2.5-7b-instruct-{quant}-00001-of-00002.gguf"
        if p.exists():
            return p
    raise FileNotFoundError(quant)
