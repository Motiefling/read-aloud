"""Characterization: novel write routes (create, tags, rename, updates, delete).

Describes CURRENT behavior, including quirks. Background scrapes and update
checks are stubbed; the snapshot records what the app asked them to do.
"""

from .fixture_data import LONG, PAUSED, SHORT

NOVEL_ID = "/api/novels/{novel_id}"


def test_create_novel(env):
    api = env.api
    api.call("POST", "/api/novels", "user_a",
             json={"url": "https://www.ttkan.co/novel/chapters/new-one", "title": "New One",
                   "max_chapters": 10})
    api.call("POST", "/api/novels", note="no title, start chapter override",
             json={"url": "https://funs.me/book/42.html",
                   "start_chapter_url": "https://funs.me/mtext/42/7.html"})
    api.call("POST", "/api/novels", note="missing url", json={"title": "x"})
    api.call("POST", "/api/novels", note="unsupported site is accepted here",
             json={"url": "https://unknown.example/novel"})
    env.snapshot()


def test_set_tags(env):
    api = env.api
    route = NOVEL_ID + "/tags"
    api.call("PUT", route, "user_a", novel_id=SHORT,
             json={"tags": ["  Slice  of   Life ", "slice of life", "CHINESE", ""]})
    api.call("PUT", route, "user_b", note="tags are per novel, not per user",
             novel_id=SHORT, json={"tags": ["mine"]})
    api.call("GET", NOVEL_ID, "user_a", novel_id=SHORT)
    api.call("PUT", route, note="too long", novel_id=SHORT, json={"tags": ["x" * 41]})
    api.call("PUT", route, note="too many", novel_id=SHORT,
             json={"tags": [f"t{i}" for i in range(21)]})
    api.call("PUT", route, note="empty list clears", novel_id=LONG, json={"tags": []})
    api.call("PUT", route, novel_id="missing-novel", json={"tags": ["a"]})
    env.snapshot()


def test_rename_novel(env):
    api = env.api
    api.call("PATCH", NOVEL_ID, novel_id=PAUSED, json={"title": "Third Novel"})
    api.call("PATCH", NOVEL_ID, note="empty title allowed", novel_id=SHORT, json={"title": ""})
    api.call("PATCH", NOVEL_ID, novel_id="missing-novel", json={"title": "x"})
    env.snapshot()


def test_check_updates(env):
    api = env.api
    route = NOVEL_ID + "/check-updates"
    r = api.call("POST", route, note="stub reports updates", novel_id=SHORT)
    job = r.json()["job_id"]
    env.wait_for(lambda: env.query("SELECT status FROM jobs WHERE id = ?", (job,))[0][0] != "running")
    r = api.call("POST", route, note="stub reports none", novel_id=LONG)
    job = r.json()["job_id"]
    env.wait_for(lambda: env.query("SELECT status FROM jobs WHERE id = ?", (job,))[0][0] != "running")
    api.call("POST", route, novel_id="missing-novel")
    env.snapshot()


def test_check_updates_without_chapters(env):
    env.query("DELETE FROM chapters WHERE novel_id = ?", (PAUSED,))
    env.mark_baseline()
    env.api.call("POST", NOVEL_ID + "/check-updates", novel_id=PAUSED)
    env.snapshot()


def test_add_chapters(env):
    api = env.api
    route = NOVEL_ID + "/add-chapters"
    api.call("POST", route, note="not in queue: gets next position", novel_id=SHORT,
             json={"max_chapters": 3})
    api.call("POST", route, note="already queued", novel_id=PAUSED,
             json={"start_url": "https://www.dxmwx.org/read/999_4.html"})
    api.call("POST", route, novel_id="missing-novel", json={})
    env.snapshot()


def test_delete_novel(env):
    api = env.api
    api.call("DELETE", NOVEL_ID, "user_b", note="any user can delete any novel", novel_id=LONG)
    api.call("GET", NOVEL_ID, novel_id=LONG)
    api.call("GET", "/api/me", "user_a")
    api.call("DELETE", NOVEL_ID, novel_id=LONG)
    env.snapshot()
