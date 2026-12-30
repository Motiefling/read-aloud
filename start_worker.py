"""
Starts the GPU worker (translation and narration) with config.worker.yaml.

Usage:
    python start_worker.py [--pools translate,render]

Ctrl+C finishes the chapters in progress and shuts vLLM down; a second Ctrl+C stops at once.
"""

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CONFIG = ROOT / "config.worker.yaml"


def main() -> int:
    if not CONFIG.is_file():
        sys.exit(f"{CONFIG} not found: copy config.yaml.example and fill in the worker's settings")
    os.chdir(ROOT)
    os.environ["READ_ALOUD_CONFIG"] = str(CONFIG)
    from readaloud.apps.worker.__main__ import main as run_worker
    return run_worker(["--config", str(CONFIG), *sys.argv[1:]])


if __name__ == "__main__":
    sys.exit(main())
