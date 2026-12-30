from __future__ import annotations

from pydantic import BaseModel


class InternalApiSettings(BaseModel):
    """How the worker reaches the server's /internal endpoints (over Tailscale)."""
    base_url: str = "http://localhost:8800"
    request_timeout_seconds: float = 30.0
    # New server and worker only: the shared secret every /internal request carries (D13). Same
    # value in the server's and the worker's config; required in production (require_login on).
    token: str | None = None


class CelerySettings(BaseModel):
    """Old worker only; removed with Celery at step 14."""
    broker_url: str = "redis://localhost:6379/0"
    result_backend: str = "redis://localhost:6379/0"


class VllmSettings(BaseModel):
    """The vLLM server the worker manages in WSL (decision E). Localhost only."""
    wsl_distro: str = "Ubuntu"
    venv: str = "~/vllm-env"
    hf_cache: str = ""                       # HF hub cache as WSL sees it ('' = vLLM's default)
    port: int = 18000
    gpu_memory_utilization: float = 0.6
    max_model_len: int = 8192
    max_concurrency: int = 32
    token_block_file: str = ""               # blocked token ids JSON (python -m bench.token_block); '' = none
    start_timeout_s: int = 900
    sleep_after_idle_s: int = 300            # put to sleep (weights to CPU RAM) after this long idle
    stop_after_idle_s: int = 1800            # shut down after this long idle
    log_path: str = "logs/vllm.log"


class GamingSettings(BaseModel):
    """Gaming mode (decision F): pause when other programs need the GPU."""
    auto: bool = True
    others_vram_threshold_mb: int = 6000     # pause when other programs use more than this
    resume_after_below_s: int = 300          # ... and resume once they've stayed below it this long
    poll_s: int = 10
    cpu_narration_while_paused: bool = False
    baseline_vram_mb: float | None = None    # desktop use with nothing of ours loaded; None = read at start


class WorkerSettings(BaseModel):
    worker_id: str = "worker"
    translate_lease_limit: int = 8           # sections per translate lease batch (run concurrently)
    render_loops: int = 2                    # narration loops, each with its own TTS engine (PERF_LOG P3)
    long_poll_s: int = 30
    heartbeat_s: int = 30
    control_port: int = 8790                 # localhost control API (gaming-mode toggle)
    vllm: VllmSettings = VllmSettings()
    gaming: GamingSettings = GamingSettings()
