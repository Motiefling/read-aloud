"""The vLLM server process in WSL: start, health, sleep, wake, stop (decision E).

Binds 127.0.0.1 only: WSL forwards it to Windows' localhost, and the dev endpoints that sleep
mode needs (``VLLM_SERVER_DEV_MODE=1``: ``/sleep``, ``/wake_up``, ``/is_sleeping``) must
never be reachable from the network (CLAUDE.md invariant). Sleep level 1 moves the weights to
CPU RAM and frees ~18 GB within seconds; waking takes ~1 s (perf_engines_run2.md).
"""

from __future__ import annotations

import shlex
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path

import httpx

PLUGIN_DIR = Path(__file__).resolve().parent / "plugin"


def to_wsl(path: str | Path) -> str:
    """'C:\\Users\\x' -> '/mnt/c/Users/x'; WSL paths pass through."""
    p = str(path).replace("\\", "/")
    if len(p) > 1 and p[1] == ":":
        return f"/mnt/{p[0].lower()}{p[2:]}"
    return p


@dataclass
class VllmLaunch:
    model_id: str
    quantization: str | None = None      # None: let vLLM read it from the checkpoint (AWQ does)
    wsl_distro: str = "Ubuntu"
    venv: str = "~/vllm-env"
    hf_cache: str = ""                   # WSL or Windows path of the HF hub cache; '' = vLLM's default
    port: int = 18000
    gpu_memory_utilization: float = 0.6
    max_model_len: int = 8192
    token_block_file: str = ""           # blocked token ids JSON; '' = no token block
    served_model_name: str = "readaloud"
    extra_args: list[str] = field(default_factory=list)
    seed: int = 1234


class VllmServer:
    host = "127.0.0.1"

    def __init__(self, launch: VllmLaunch, log_path: Path) -> None:
        self.launch = launch
        self.log_path = Path(log_path)
        self.proc: subprocess.Popen | None = None
        self._log = None

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.launch.port}"

    @property
    def token_block_loaded(self) -> bool:
        return bool(self.launch.token_block_file)

    def _wsl(self, script: str) -> list[str]:
        return ["wsl.exe", "-d", self.launch.wsl_distro, "--", "bash", "-lc", script]

    def command(self) -> str:
        L = self.launch
        args = [L.model_id, "--served-model-name", L.served_model_name, "--host", self.host, "--port", str(L.port),
                "--gpu-memory-utilization", str(L.gpu_memory_utilization), "--max-model-len", str(L.max_model_len),
                "--generation-config", "vllm", "--seed", str(L.seed), "--enable-sleep-mode"]
        if L.quantization:
            args += ["--quantization", L.quantization]
        env = {"VLLM_SERVER_DEV_MODE": "1", "HF_HUB_OFFLINE": "1"}
        if L.hf_cache:
            env["HF_HUB_CACHE"] = to_wsl(L.hf_cache)
        if L.token_block_file:
            args += ["--logits-processors", "cjk_block:CJKBlockProcessor"]
            env["PYTHONPATH"] = to_wsl(PLUGIN_DIR)
            env["CJK_BLOCK_FILE"] = to_wsl(L.token_block_file)
        args += L.extra_args
        exports = " ".join(f"{k}={shlex.quote(v)}" for k, v in env.items())
        return f"source {L.venv}/bin/activate && export {exports} && exec vllm serve {' '.join(map(shlex.quote, args))}"

    # ---------------- lifecycle ----------------
    def start(self) -> None:
        if self.proc and self.proc.poll() is None:
            return
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log = open(self.log_path, "a", encoding="utf-8")
        script = self.command()
        self._log.write(f"\n=== start {time.strftime('%Y-%m-%d %H:%M:%S')}\n{script}\n")
        self._log.flush()
        self.proc = subprocess.Popen(self._wsl(script), stdout=self._log, stderr=subprocess.STDOUT)

    def healthy(self) -> bool:
        try:
            return httpx.get(self.base_url + "/health", timeout=3).status_code == 200
        except httpx.HTTPError:
            return False

    def exited(self) -> bool:
        return self.proc is not None and self.proc.poll() is not None

    def wait_ready(self, timeout_s: float = 900) -> None:
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout_s:
            if self.exited():
                raise RuntimeError(f"vLLM exited with {self.proc.returncode}; see {self.log_path}")
            if self.healthy():
                return
            time.sleep(2)
        raise TimeoutError(f"vLLM not ready after {timeout_s:.0f} s; see {self.log_path}")

    def sleep(self, level: int = 1) -> None:
        httpx.post(self.base_url + f"/sleep?level={level}", timeout=120).raise_for_status()

    def wake(self) -> None:
        httpx.post(self.base_url + "/wake_up", timeout=120).raise_for_status()

    def is_sleeping(self) -> bool:
        try:
            return bool(httpx.get(self.base_url + "/is_sleeping", timeout=5).json().get("is_sleeping"))
        except httpx.HTTPError:
            return False

    def stop(self) -> None:
        # "[v]llm" so pkill can't match the bash running this command
        subprocess.run(self._wsl("pkill -INT -f '[v]llm serve' ; sleep 10 ; pkill -9 -f '[v]llm serve' ; true"),
                       capture_output=True, timeout=120)
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.proc = None
        if self._log:
            self._log.close()
            self._log = None
