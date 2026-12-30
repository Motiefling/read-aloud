"""Gaming mode from Port's PC (decision F).

    python -m readaloud.apps.cli.gaming on       pause read-aloud's GPU work now
    python -m readaloud.apps.cli.gaming off      keep working even if the GPU is busy
    python -m readaloud.apps.cli.gaming auto     back to the automatic VRAM trigger
    python -m readaloud.apps.cli.gaming status   what the worker is doing

``scripts/gaming.bat on`` does the same. Talks to the server (``internal_api.base_url``),
which passes the setting to the worker within a few seconds.
"""

from __future__ import annotations

import argparse
import sys

import httpx

from ...base.config import load_settings
from ...contracts.v1 import auth_headers


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="gaming", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("setting", choices=["on", "off", "auto", "status"])
    ap.add_argument("--server", help="server URL (default: internal_api.base_url from config)")
    ap.add_argument("--config")
    a = ap.parse_args(argv)
    api = load_settings(a.config).internal_api
    base = (a.server or api.base_url).rstrip("/") + "/internal/v1/control"
    headers = auth_headers(api.token)
    try:
        if a.setting == "status":
            r = httpx.get(base, headers=headers, timeout=10)
        else:
            r = httpx.put(base + "/gaming", json={"contract": "v1", "gaming": a.setting}, headers=headers,
                          timeout=10)
        r.raise_for_status()
    except httpx.HTTPError as e:
        print(f"couldn't reach the server at {base}: {e}", file=sys.stderr)
        return 1
    st = r.json()
    print(f"gaming mode: {st['gaming']}")
    for w in st.get("workers", []):
        print(f"  {w['worker_id']}: {'PAUSED' if w['paused'] else 'working'} ({w['reason']}); vLLM {w['engine_state']}, "
              f"other programs {w.get('others_vram_mb') or 0:.0f} MB, ours {w.get('own_vram_mb') or 0:.0f} MB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
