"""python -m readaloud.apps.server [--config FILE] [--host 127.0.0.1] [--port 8800]

Runs the new server (compatibility routes, /internal/v1, the PWA). Binds localhost unless told
otherwise; in production it sits behind Tailscale (CLAUDE.md invariant).
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m readaloud.apps.server")
    ap.add_argument("--config", type=Path)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int)
    a = ap.parse_args(argv)
    if a.config:
        os.environ["READ_ALOUD_CONFIG"] = str(a.config.resolve())   # the old app's settings read it too
    import uvicorn

    from ...base.config import load_settings
    from .compat_app import build_deps, create_app
    from .startup_checks import EXIT_CODE, StartupRefused
    settings = load_settings(a.config)
    try:
        deps = build_deps(settings)
    except StartupRefused as e:
        print(e, file=sys.stderr, flush=True)
        return EXIT_CODE
    uvicorn.run(create_app(deps), host=a.host, port=a.port or settings.server.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
