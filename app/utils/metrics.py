"""
Persistent performance metrics for the GPU worker.

Appends JSON Lines records to ``<repo>/data/metrics/worker_metrics.jsonl``.
Every record carries ``ts`` (ISO 8601), ``run_id`` (one UUID per worker
process) and ``record_type``.  Record types:

* ``model_load``    — once per worker start
* ``generate_call`` — every Qwen ``generate()``
* ``chapter``       — one per processed chapter

This module only observes: it never changes inference behaviour.  All
public helpers swallow their own errors so instrumentation can't take the
worker down.

The worker runs Celery with ``--pool=solo``, so a single module-level
"current chapter" is enough; no thread-locals needed.
"""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

from app.config import BASE_DIR

logger = logging.getLogger(__name__)

METRICS_DIR = BASE_DIR / "data" / "metrics"
METRICS_FILE = METRICS_DIR / "worker_metrics.jsonl"
WORKER_LOG_FILE = METRICS_DIR / "worker.log"

RUN_ID = str(uuid.uuid4())

_write_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Low-level writing
# ---------------------------------------------------------------------------

def write_record(record_type: str, **fields) -> None:
    """Append one JSON object to the metrics file."""
    record = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "run_id": RUN_ID,
        "record_type": record_type,
        **fields,
    }
    try:
        METRICS_DIR.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, ensure_ascii=False, default=str)
        with _write_lock, open(METRICS_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        logger.warning("Failed to write %s metrics record", record_type, exc_info=True)


def setup_file_logging(target: logging.Logger | None = None, fmt: str | None = None) -> None:
    """Mirror log output to a rotating ``data/metrics/worker.log``."""
    target = target or logging.getLogger()
    try:
        if any(getattr(h, "_read_aloud_metrics", False) for h in target.handlers):
            return
        METRICS_DIR.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(
            WORKER_LOG_FILE, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8",
        )
        handler._read_aloud_metrics = True  # type: ignore[attr-defined]
        handler.setFormatter(logging.Formatter(
            fmt or "[%(asctime)s: %(levelname)s/%(processName)s] %(name)s: %(message)s"
        ))
        target.addHandler(handler)
    except Exception:
        logger.warning("Could not set up worker.log file handler", exc_info=True)


# ---------------------------------------------------------------------------
# CUDA helpers (torch imported lazily — the API server imports tasks.py too)
# ---------------------------------------------------------------------------

def _cuda():
    try:
        import torch
        if torch.cuda.is_available():
            return torch
    except Exception:
        pass
    return None


def cuda_sync() -> None:
    torch = _cuda()
    if torch is not None:
        try:
            torch.cuda.synchronize()
        except Exception:
            pass


def cuda_memory() -> dict:
    torch = _cuda()
    if torch is None:
        return {}
    try:
        return {
            "cuda_allocated_mb": round(torch.cuda.memory_allocated() / 2**20, 1),
            "cuda_reserved_mb": round(torch.cuda.memory_reserved() / 2**20, 1),
        }
    except Exception:
        return {}


# ---------------------------------------------------------------------------
# GPU utilisation sampler (pynvml)
# ---------------------------------------------------------------------------

_current_phase = "idle"


def set_phase(phase: str) -> str:
    """Set the phase GPU samples are tagged with; returns the previous one."""
    global _current_phase
    prev = _current_phase
    _current_phase = phase
    return prev


class GpuSampler:
    """Background thread sampling GPU busy %, mem-controller %, VRAM, power."""

    def __init__(self, interval: float = 1.0, device_index: int = 0):
        self.interval = interval
        self.device_index = device_index
        self._samples: list[tuple[str, float, float, float, float]] = []
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self.enabled = False

    def start(self) -> None:
        try:
            import pynvml
            pynvml.nvmlInit()
            self._nvml = pynvml
            self._handle = pynvml.nvmlDeviceGetHandleByIndex(self.device_index)
        except Exception as exc:
            logger.warning("GPU sampling disabled (pynvml unavailable: %s)", exc)
            return
        self.enabled = True
        self._thread = threading.Thread(target=self._run, name="gpu-sampler", daemon=True)
        self._thread.start()
        logger.info("GPU sampler started (every %.1fs)", self.interval)

    def _run(self) -> None:
        nv = self._nvml
        failures = 0
        while not self._stop.wait(self.interval):
            try:
                util = nv.nvmlDeviceGetUtilizationRates(self._handle)
                mem = nv.nvmlDeviceGetMemoryInfo(self._handle)
                power = nv.nvmlDeviceGetPowerUsage(self._handle) / 1000.0
                sample = (_current_phase, float(util.gpu), float(util.memory),
                          mem.used / 2**20, power)
                with self._lock:
                    self._samples.append(sample)
                failures = 0
            except Exception as exc:
                failures += 1
                if failures == 1:
                    logger.warning("GPU sample failed: %s", exc)
                if failures >= 30:
                    logger.warning("GPU sampler giving up after repeated failures")
                    self.enabled = False
                    return

    def take_window(self) -> dict:
        """Return per-phase mean/max stats for samples since last call, then clear."""
        with self._lock:
            samples, self._samples = self._samples, []
        if not samples:
            return {}
        by_phase: dict[str, list] = {}
        for s in samples:
            by_phase.setdefault(s[0], []).append(s[1:])
        out = {}
        names = ("gpu_busy_pct", "mem_ctrl_pct", "vram_used_mb", "power_w")
        for phase, rows in by_phase.items():
            stats: dict = {"samples": len(rows)}
            for i, name in enumerate(names):
                vals = [r[i] for r in rows]
                stats[f"{name}_mean"] = round(sum(vals) / len(vals), 1)
                stats[f"{name}_max"] = round(max(vals), 1)
            out[phase] = stats
        return out


sampler = GpuSampler()


# ---------------------------------------------------------------------------
# Per-chapter collector
# ---------------------------------------------------------------------------

_TIMING_KEYS = (
    "opencc_s", "qwen_s", "opus_mt_s", "title_s", "tts_synth_s", "mp3_s", "api_report_s",
)


class ChapterMetrics:
    def __init__(self, *, novel_id, chapter_id, chapter_number, path, warm):
        self.fields: dict = {
            "novel_id": novel_id,
            "chapter_id": chapter_id,
            "chapter_number": chapter_number,
            "path": path,
            "warm": warm,
            "zh_chars": None,
            "en_chars": None,
            "qwen_chunks": 0,
            "tts_utterances": None,
            "tts_failed_utterances": None,
            "audio_duration_s": None,
            "mp3_bytes": None,
            "opus_mt_triggered": False,
            "opus_mt_zh_chars": 0,
            "pinyin_retries": 0,
            "chunks_hit_max_new_tokens": 0,
        }
        self.timings = {k: 0.0 for k in _TIMING_KEYS}
        self.qwen_output_tokens = 0
        self.start = time.perf_counter()


_chapter: ChapterMetrics | None = None
_chapters_begun = 0


def begin_chapter(*, novel_id, chapter_id, chapter_number, path) -> None:
    """Start collecting for a chapter (discarding any unfinished one)."""
    global _chapter, _chapters_begun
    set_phase("idle")
    try:
        _chapter = ChapterMetrics(
            novel_id=novel_id, chapter_id=chapter_id, chapter_number=chapter_number,
            path=path, warm=_chapters_begun > 0,
        )
        _chapters_begun += 1
        torch = _cuda()
        if torch is not None:
            torch.cuda.reset_peak_memory_stats()
        sampler.take_window()  # drop samples from before this chapter
    except Exception:
        logger.warning("begin_chapter metrics failed", exc_info=True)


def set_path(path: str) -> None:
    if _chapter is not None:
        _chapter.fields["path"] = path


def note(**fields) -> None:
    """Set chapter fields (sizes, flags)."""
    if _chapter is not None:
        _chapter.fields.update(fields)


def add_time(key: str, seconds: float) -> None:
    if _chapter is not None:
        _chapter.timings[key] = _chapter.timings.get(key, 0.0) + seconds


@contextmanager
def phase(timing_key: str | None, gpu_phase: str | None = None, sync: bool = True):
    """Time a block into the current chapter and tag GPU samples with ``gpu_phase``.

    ``torch.cuda.synchronize()`` runs on entry and exit (phase boundaries)
    when ``sync`` is true.
    """
    prev = set_phase(gpu_phase) if gpu_phase else None
    if sync:
        cuda_sync()
    start = time.perf_counter()
    try:
        yield
    finally:
        if sync:
            cuda_sync()
        elapsed = time.perf_counter() - start
        if timing_key:
            add_time(timing_key, elapsed)
        if gpu_phase:
            set_phase(prev or "idle")


def record_generate(*, kind, chunk_index, input_chars, input_tokens, output_tokens,
                    elapsed_s, temperature, max_new_tokens) -> None:
    """Write a ``generate_call`` record and fold it into the current chapter."""
    try:
        hit_max = output_tokens >= max_new_tokens
        ch = _chapter
        write_record(
            "generate_call",
            chapter_id=ch.fields["chapter_id"] if ch else None,
            chapter_number=ch.fields["chapter_number"] if ch else None,
            kind=kind,
            chunk_index=chunk_index,
            input_chars=input_chars,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            elapsed_s=round(elapsed_s, 3),
            tokens_per_s=round(output_tokens / elapsed_s, 2) if elapsed_s > 0 else None,
            temperature=temperature,
            max_new_tokens=max_new_tokens,
            hit_max_new_tokens=hit_max,
        )
        if ch is not None and kind != "title":
            ch.qwen_output_tokens += output_tokens
            if kind in ("chapter_single", "chunk"):
                ch.fields["qwen_chunks"] += 1
            if kind == "pinyin_retry":
                ch.fields["pinyin_retries"] += 1
            if hit_max:
                ch.fields["chunks_hit_max_new_tokens"] += 1
    except Exception:
        logger.warning("record_generate failed", exc_info=True)


def end_chapter(status: str) -> None:
    """Write the ``chapter`` record for the current chapter and clear it."""
    global _chapter
    set_phase("idle")
    ch, _chapter = _chapter, None
    if ch is None:
        return
    try:
        total = time.perf_counter() - ch.start
        t = {k: round(v, 3) for k, v in ch.timings.items()}
        f = ch.fields
        measured = sum(ch.timings.values())
        zh = f.get("zh_chars") or 0
        audio = f.get("audio_duration_s")
        synth = ch.timings["tts_synth_s"]
        qwen = ch.timings["qwen_s"]

        gpu = {}
        torch = _cuda()
        if torch is not None:
            gpu = {
                "peak_allocated_mb": round(torch.cuda.max_memory_allocated() / 2**20, 1),
                "reserved_mb": round(torch.cuda.memory_reserved() / 2**20, 1),
            }

        write_record(
            "chapter",
            status=status,
            **f,
            timings_s={**t, "other_s": round(max(total - measured, 0.0), 3),
                       "chapter_total_s": round(total, 3)},
            qwen_output_tokens=ch.qwen_output_tokens,
            qwen_tokens_per_s=round(ch.qwen_output_tokens / qwen, 2) if qwen > 0 else None,
            s_per_1k_zh_total=round(total / (zh / 1000), 2) if zh else None,
            qwen_s_per_1k_zh=round(qwen / (zh / 1000), 2) if zh and qwen else None,
            tts_rtf=round(audio / synth, 2) if audio and synth > 0 else None,
            gpu_memory=gpu,
            gpu_util_by_phase=sampler.take_window() if sampler.enabled else None,
        )
    except Exception:
        logger.warning("end_chapter metrics failed", exc_info=True)
