"""Characterization: every read (GET) route under /api, as each identity.

Describes CURRENT behavior, including quirks (see README.md).
"""

from .fixture_data import LONG, PAUSED, SHORT

NOVEL_ID = "/api/novels/{novel_id}"


def test_novels_list_and_detail(env):
    api = env.api
    api.each_identity("GET", "/api/novels")
    for nid in (LONG, SHORT, PAUSED, "missing-novel"):
        api.call("GET", NOVEL_ID, novel_id=nid)
    env.snapshot()


def test_cover(env):
    api = env.api
    for nid in (LONG, SHORT, "missing-novel"):
        api.call("GET", NOVEL_ID + "/cover", novel_id=nid)
    env.snapshot()


def test_chapter_lists(env):
    api = env.api
    for nid in (LONG, SHORT, PAUSED, "missing-novel"):
        api.call("GET", NOVEL_ID + "/chapters", novel_id=nid)
    env.snapshot()


def test_chapter_detail_each_status(env):
    api = env.api
    route = NOVEL_ID + "/chapters/{chapter_num}"
    # current hashes, stale hashes, never stamped, translated, scraped, error, missing
    for n in (1, 16, 19, 21, 30, 42, 99):
        api.call("GET", route, novel_id=LONG, chapter_num=n)
    api.call("GET", route, note="non-integer chapter", novel_id=LONG, chapter_num="abc")
    env.snapshot()


def test_chapter_audio(env):
    api = env.api
    route = NOVEL_ID + "/chapters/{chapter_num}/audio"
    api.call("GET", route, note="audio_ready, file on disk", novel_id=LONG, chapter_num=1)
    api.call("GET", route, note="audio_ready, file missing", novel_id=LONG, chapter_num=20)
    api.call("GET", route, note="translated, no audio", novel_id=LONG, chapter_num=21)
    api.call("GET", route, note="no such chapter", novel_id=LONG, chapter_num=99)
    env.snapshot()


def test_playback_get(env):
    api = env.api
    route = NOVEL_ID + "/playback"
    for nid in (LONG, SHORT, "missing-novel"):
        api.each_identity("GET", route, novel_id=nid)
    env.snapshot()


def test_jobs_list_and_detail(env):
    api = env.api
    api.each_identity("GET", "/api/jobs")
    for jid in ("job-long-processing-failed", "job-long-processing-running", "missing-job"):
        api.call("GET", "/api/jobs/{job_id}", job_id=jid)
    env.snapshot()


def test_replacement_lists(env):
    api = env.api
    route = NOVEL_ID + "/replacements/{kind}"
    for nid in (LONG, SHORT, "missing-novel"):
        for kind in ("pre", "post"):
            api.call("GET", route, novel_id=nid, kind=kind)
    api.call("GET", route, note="unknown kind", novel_id=LONG, kind="mid")
    env.snapshot()


def test_voices_list(env):
    env.api.each_identity("GET", "/api/settings/voices")
    env.snapshot()


def test_queue_list(env):
    env.api.each_identity("GET", "/api/queue")
    env.snapshot()


def test_me(env):
    env.api.each_identity("GET", "/api/me")
    env.api.call("GET", "/api/me", note="no header vs explicit 'local' are the same user")
    env.snapshot()


def test_me_header_is_case_insensitive(env):
    env.api.client.headers.update({"Tailscale-User-Login": "  User-A@Example.COM "})
    r = env.api.client.get("/api/me")
    env.extra["mixed_case_header_user_id"] = r.json()["user_id"]
    env.api.client.headers.pop("Tailscale-User-Login")
    env.api.call("GET", "/api/me", "user_a")
    env.snapshot()


def test_notes_list(env):
    api = env.api
    for nid in (LONG, SHORT, PAUSED):
        api.each_identity("GET", NOVEL_ID + "/notes", novel_id=nid)
    env.snapshot()


def test_notes_search(env):
    api = env.api
    for q in ("auction", "private", "100%", "sure_thing", "   ", "nothing-matches"):
        api.each_identity("GET", "/api/notes/search", params={"q": q})
    api.call("GET", "/api/notes/search", note="missing q parameter")
    env.snapshot()
