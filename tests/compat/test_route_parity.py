"""The compatibility app serves every route the old app serves (same method and path)."""

from app.main import app as old_app
from readaloud.apps.server.compat_app import create_app


def _routes(app):
    out = set()
    for r in app.routes:
        if r.path.startswith(("/api", "/internal", "/ws")):
            for m in getattr(r, "methods", None) or {"WS"}:
                out.add(f"{m} {r.path}")
    return out


def test_every_old_route_exists():
    from readaloud.apps.server.deps import ServerDeps
    new = create_app(ServerDeps(store=None, files=None, render_preset=lambda: None), run_startup_hook=False)
    assert _routes(old_app) - _routes(new) == set()
