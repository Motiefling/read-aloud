"""Route coverage for the characterization snapshots.

Named to run last, after the other tests have written their snapshots.
"""

import json

from app.main import app

from .snapshot import SNAPSHOT_DIR


def _api_routes() -> set[str]:
    out = set()
    for r in app.routes:
        if not r.path.startswith(("/api", "/internal", "/ws")):
            continue
        for m in getattr(r, "methods", None) or {"WS"}:
            out.add(f"{m} {r.path}")
    return out


def test_every_route_is_characterized():
    """Every /api, /internal and /ws route appears in at least one snapshot."""
    seen = set()
    for path in SNAPSHOT_DIR.glob("*.json"):
        for call in json.loads(path.read_text(encoding="utf-8")).get("calls", []):
            seen.add(call["route"])
    missing = sorted(_api_routes() - seen)
    assert not missing, f"Routes without a characterization snapshot: {missing}"
