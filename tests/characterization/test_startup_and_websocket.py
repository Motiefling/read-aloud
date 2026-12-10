"""Characterization: what server startup rewrites, and the websocket.

Describes CURRENT behavior, including quirks.
"""

from .snapshot import Normalizer, assert_snapshot


def test_startup_rewrites_state(env):
    """Startup marks queued/running jobs interrupted and resets active/scraping novels."""
    assert_snapshot("test_startup_rewrites_state", Normalizer().value({
        "describes": "CURRENT behavior: DB changes made by the app's startup hook",
        "db_changes": env.startup_changes,
    }))


def test_websocket_accepts_and_stays_silent(env):
    """The socket accepts connections and ignores client messages. Nothing in the server
    process ever calls the notify_* helpers, so no message is ever pushed."""
    with env.client.websocket_connect("/ws/notifications") as ws:
        ws.send_text("ping")
    from app.api.websocket import manager
    env.extra["connections_after_close"] = len(manager.active_connections)
    env.api.calls.append({"route": "WS /ws/notifications", "status": "accepted"})
    env.snapshot()
