"""Phase 0 characterization tests (tests/characterization/test_startup_and_websocket.py), run against the
compatibility layer. See conftest.py for how snapshots are compared."""

from tests.characterization.test_startup_and_websocket import *  # noqa: F401,F403

from tests.characterization.snapshot import Normalizer  # noqa: E402

from .conftest import assert_compat_snapshot  # noqa: E402


def test_startup_rewrites_state(env):  # noqa: F811  (compares against the compat override)
    """Startup marks queued/running jobs interrupted and resets active/scraping novels."""
    assert_compat_snapshot("test_startup_rewrites_state", Normalizer().value({
        "describes": "CURRENT behavior: DB changes made by the app's startup hook",
        "db_changes": env.startup_changes,
    }))
