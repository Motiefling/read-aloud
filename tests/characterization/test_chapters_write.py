"""Characterization: chapter write routes and playback state.

Describes CURRENT behavior, including quirks.
"""

from .fixture_data import LONG, SHORT

CHAPTER = "/api/novels/{novel_id}/chapters/{chapter_num}"


def test_rename_chapter(env):
    api = env.api
    api.call("PATCH", CHAPTER, novel_id=LONG, chapter_num=30, json={"title": "The Auction"})
    api.call("GET", CHAPTER, novel_id=LONG, chapter_num=30)
    api.call("PATCH", CHAPTER, novel_id=LONG, chapter_num=99, json={"title": "x"})
    env.snapshot()


def test_delete_chapter(env):
    api = env.api
    api.call("DELETE", CHAPTER, note="audio_ready with listened + notes", novel_id=LONG,
             chapter_num=3)
    api.call("DELETE", CHAPTER, note="scraped", novel_id=LONG, chapter_num=30)
    api.call("DELETE", CHAPTER, note="audio file already missing", novel_id=LONG, chapter_num=20)
    api.call("DELETE", CHAPTER, novel_id=LONG, chapter_num=99)
    api.call("GET", "/api/novels/{novel_id}", novel_id=LONG)
    api.call("GET", "/api/me", "user_a")
    env.snapshot()


def test_retry_chapter(env):
    api = env.api
    route = CHAPTER + "/retry"
    for n, why in ((42, "error"), (1, "audio_ready"), (21, "translated"), (30, "scraped")):
        api.call("POST", route, note=why, novel_id=LONG, chapter_num=n)
    api.call("POST", route, note="novel not queued: gets a position", novel_id=SHORT,
             chapter_num=2)
    api.call("POST", route, novel_id=LONG, chapter_num=99)
    env.snapshot()


def test_retry_chapter_edge_cases(env):
    env.query("UPDATE chapters SET status = 'pending' WHERE id = 'ch-novel-long-0031'")
    (env.data_dir / "novels" / LONG / "chapter_0032.zh.txt").unlink()
    env.mark_baseline()
    api = env.api
    api.call("POST", CHAPTER + "/retry", note="pending status", novel_id=LONG, chapter_num=31)
    api.call("POST", CHAPTER + "/retry", note="no .zh.txt", novel_id=LONG, chapter_num=32)
    env.snapshot()


def test_reprocess_tts(env):
    api = env.api
    route = CHAPTER + "/reprocess-tts"
    for n, why in ((1, "audio_ready"), (21, "translated"), (42, "error, no .en.txt"),
                   (30, "scraped")):
        api.call("POST", route, note=why, novel_id=LONG, chapter_num=n)
    api.call("POST", route, note="novel not queued", novel_id=SHORT, chapter_num=1)
    api.call("POST", route, novel_id=LONG, chapter_num=99)
    env.snapshot()


def test_save_playback(env):
    api = env.api
    route = "/api/novels/{novel_id}/playback"
    api.call("PUT", route, "user_a", novel_id=LONG,
             json={"chapter_number": 7, "position_seconds": 1.25})
    api.call("PUT", route, "user_b", novel_id=LONG,
             json={"chapter_number": 2, "position_seconds": 30, "playback_speed": 3.0})
    api.call("PUT", route, note="anonymous is user 'local', not legacy ''", novel_id=LONG,
             json={"chapter_number": 9, "position_seconds": 0})
    api.call("PUT", route, "user_a", note="unknown novel is accepted", novel_id="missing-novel",
             json={"chapter_number": 1, "position_seconds": 0})
    api.call("PUT", route, note="missing field", novel_id=LONG, json={"chapter_number": 1})
    api.each_identity("GET", route, novel_id=LONG)
    env.snapshot()
