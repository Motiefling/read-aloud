"""Whole-device VRAM readings. On Windows (WDDM) nvidia-smi can't attribute memory to
processes (every process shows [N/A]), so gaming mode works from device totals
(``core.worker.gaming``)."""

from __future__ import annotations

import subprocess


def device_used_mb(index: int = 0) -> float | None:
    try:
        r = subprocess.run(["nvidia-smi", f"--id={index}", "--query-gpu=memory.used", "--format=csv,noheader,nounits"],
                           capture_output=True, text=True, timeout=20)
        return float(r.stdout.strip().splitlines()[0])
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        return None


def device_total_mb(index: int = 0) -> float | None:
    try:
        r = subprocess.run(["nvidia-smi", f"--id={index}", "--query-gpu=memory.total", "--format=csv,noheader,nounits"],
                           capture_output=True, text=True, timeout=20)
        return float(r.stdout.strip().splitlines()[0])
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        return None
