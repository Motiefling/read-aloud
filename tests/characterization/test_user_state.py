"""Characterization: per-user settings, listened chapters and the localStorage migration.

Describes CURRENT behavior, including quirks.
"""

from .fixture_data import LONG, SHORT


def test_user_settings(env):
    api = env.api
    route = "/api/me/settings/{key}"
    api.call("PUT", route, "user_a", key="novel_sort", json={"value": "title"})
    api.call("PUT", route, "user_b", key="novel_tags", json={"value": ["chinese", "done"]})
    api.call("PUT", route, key="hide_read", json={"value": False})
    api.call("PUT", route, "user_a", note="null value", key="novel_filter", json={"value": None})
    api.call("PUT", route, note="unknown key", key="theme", json={"value": "dark"})
    api.call("PUT", route, note="missing value", key="hide_read", json={})
    api.each_identity("GET", "/api/me")
    env.snapshot()


def test_listened(env):
    api = env.api
    route = "/api/me/listened/{novel_id}/{chapter_number}"
    api.call("PUT", route, "user_b", novel_id=LONG, chapter_number=1)
    api.call("PUT", route, "user_b", note="repeat is a no-op", novel_id=LONG, chapter_number=1)
    api.call("PUT", route, note="chapter that doesn't exist", novel_id=LONG, chapter_number=999)
    api.call("PUT", route, note="unknown novel: silently ignored", novel_id="missing-novel",
             chapter_number=1)
    api.call("DELETE", route, "user_a", novel_id=LONG, chapter_number=5)
    api.call("DELETE", route, "user_a", note="not marked", novel_id=LONG, chapter_number=40)
    api.call("DELETE", route, "user_b", note="other user's mark is untouched", novel_id=SHORT,
             chapter_number=4)
    api.each_identity("GET", "/api/me")
    env.snapshot()


def test_migrate_local_state(env):
    api = env.api
    payload = {
        "settings": {"novel_sort": "oldest", "chapter_sort": "asc", "unknown": 1},
        "listened": {LONG: [1, 2, 50], "missing-novel": [1]},
        "playback": {
            LONG: {"chapter_number": 2, "position_seconds": 9.5},
            SHORT: {"chapter_number": 3, "position_seconds": 1, "playback_speed": 1.0},
            "missing-novel": {"chapter_number": 1, "position_seconds": 0},
        },
    }
    api.call("POST", "/api/me/migrate", "user_a", note="existing values are not overwritten",
             json=payload)
    api.call("POST", "/api/me/migrate", "user_b", json=payload)
    api.call("POST", "/api/me/migrate", note="empty payload", json={})
    api.each_identity("GET", "/api/me")
    env.snapshot()
