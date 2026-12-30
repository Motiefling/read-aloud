"""Translation regression runner.

    python -m bench.regress run --config hf_bf16_prod [--seeds 1234 2345 3456] [--name NAME]
    python -m bench.regress compare RUN_A RUN_B [RUN_C ...] [--out report.md]
    python -m bench.regress list

Runs go to bench/results/regress/<name>/ (gitignored: they contain novel text).
``compare`` also writes each run's metrics.json next to its raw output.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from bench.regress.configs import CONFIGS, DEFAULT_SEEDS


def main() -> int:
    ap = argparse.ArgumentParser(prog="python -m bench.regress")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--config", required=True, choices=sorted(CONFIGS))
    r.add_argument("--seeds", type=int, nargs="+", default=list(DEFAULT_SEEDS))
    r.add_argument("--name")
    c = sub.add_parser("compare")
    c.add_argument("runs", nargs="+")
    c.add_argument("--out", type=Path)
    sub.add_parser("list")
    a = ap.parse_args()

    if a.cmd == "list":
        for k, v in CONFIGS.items():
            print(f"{k:20s} {v['kind']:10s} {v['describe']}")
        return 0
    if a.cmd == "run":
        from bench.regress.runner import run
        run(a.config, a.seeds, a.name)
        return 0
    if len(a.runs) < 2:
        ap.error("compare needs at least two runs")
    from bench.regress.compare import build
    md = build(a.runs)
    if a.out:
        a.out.write_text(md, encoding="utf-8")
        print(f"wrote {a.out}")
    else:
        sys.stdout.write(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
