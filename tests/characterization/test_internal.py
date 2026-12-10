"""Characterization: the /internal routes the GPU worker uses.

Describes CURRENT behavior, including quirks. These routes have no identity;
they are called without a Tailscale header, as the worker does.
"""

from .fixture_data import LONG, PAUSED, SHORT


def test_lease_next_work(env):
    api = env.api
    api.call("GET", "/internal/work/next", note="first scraped chapter of the top novel")
    api.call("GET", "/internal/work/next", note="leasing does not change the chapter: same again")
    env.snapshot()


def test_lease_when_queue_empty(env):
    env.query("UPDATE novels SET queue_position = NULL, queue_status = NULL")
    env.mark_baseline()
    env.api.call("GET", "/internal/work/next", note="docstring says 204; returns 200 null")
    env.snapshot()


def test_lease_creates_job_when_none_running(env):
    env.query("UPDATE jobs SET status = 'completed' WHERE id = 'job-long-processing-running'")
    env.query("UPDATE novels SET queue_position = 1, queue_status = 'queued' WHERE id = ?",
              (PAUSED,))
    env.query("UPDATE novels SET queue_position = 2 WHERE id = ?", (LONG,))
    env.mark_baseline()
    env.api.call("GET", "/internal/work/next", note="paused novel moved first and unpaused")
    env.snapshot()


def test_worker_chapter_flow(env):
    """One chapter through translated -> audio-ready, then the last chapters finish the novel."""
    api = env.api
    api.call("PATCH", "/internal/chapters/{chapter_id}/translated", chapter_id="ch-novel-long-0029",
             json={"title_english": "The Gate", "pre_replacements_hash": "h-pre"})
    api.call("PATCH", "/internal/chapters/{chapter_id}/translated", note="no hash keeps the old one",
             chapter_id="ch-novel-long-0021", json={"title_english": None})
    api.call("PATCH", "/internal/chapters/{chapter_id}/audio-ready", chapter_id="ch-novel-long-0029",
             json={"audio_path": "novels/novel-long/chapter_0029.mp3", "duration_seconds": 61.5,
                   "file_size_bytes": 4321, "post_replacements_hash": "h-post"})
    api.call("PATCH", "/internal/chapters/{chapter_id}/translated", chapter_id="missing-chapter",
             json={})
    api.call("PATCH", "/internal/chapters/{chapter_id}/audio-ready", chapter_id="missing-chapter",
             json={"audio_path": "x", "duration_seconds": 1, "file_size_bytes": 1})
    env.snapshot()


def test_audio_ready_completes_novel(env):
    for n in (1, 2):
        env.query("UPDATE chapters SET status = 'translated' WHERE id = ?",
                  (f"ch-novel-paused-000{n}",))
    env.query("UPDATE chapters SET status = 'audio_ready' WHERE id = 'ch-novel-paused-0003'")
    env.query("INSERT INTO jobs (id, novel_id, job_type, status, created_at, updated_at) VALUES "
              "('job-paused-processing-running', ?, 'processing', 'running', "
              "'2025-01-09 10:00:00', '2025-01-09 10:00:00')", (PAUSED,))
    env.mark_baseline()
    api = env.api
    for n in (1, 2):
        api.call("PATCH", "/internal/chapters/{chapter_id}/audio-ready",
                 chapter_id=f"ch-novel-paused-000{n}",
                 json={"audio_path": f"novels/novel-paused/chapter_000{n}.mp3",
                       "duration_seconds": 10, "file_size_bytes": 10})
    env.snapshot()


def test_chapter_error_and_reset(env):
    api = env.api
    api.call("PATCH", "/internal/chapters/{chapter_id}/error", chapter_id="ch-novel-long-0030")
    api.call("PATCH", "/internal/chapters/{chapter_id}/error", chapter_id="missing-chapter")
    route = "/internal/chapters/{chapter_id}/reset-for-tts"
    api.call("POST", route, note="audio_ready, novel not queued", chapter_id="ch-novel-short-0001")
    api.call("POST", route, note="scraped: refused", chapter_id="ch-novel-long-0031")
    api.call("POST", route, note="error is allowed", chapter_id="ch-novel-long-0042")
    api.call("POST", route, chapter_id="missing-chapter")
    env.snapshot()


def test_novel_title_and_job_updates(env):
    api = env.api
    api.call("PATCH", "/internal/novels/{novel_id}/title", novel_id=PAUSED,
             json={"title": "The Third Novel"})
    api.call("PATCH", "/internal/novels/{novel_id}/title", novel_id="missing-novel",
             json={"title": "x"})
    route = "/internal/jobs/{job_id}"
    api.call("PATCH", route, job_id="job-long-processing-running",
             json={"progress_percent": 55.5, "current_step": "Chapter 30"})
    api.call("PATCH", route, note="any status string is accepted", job_id="job-long-processing-running",
             json={"status": "banana"})
    api.call("PATCH", route, note="empty update", job_id="job-long-processing-running", json={})
    api.call("PATCH", route, job_id="missing-job", json={"status": "failed"})
    api.call("POST", "/internal/queue/wake")
    env.snapshot()


def test_worker_replacements(env):
    api = env.api
    route = "/internal/novels/{novel_id}/replacements/{kind}"
    for nid in (LONG, SHORT, "missing-novel"):
        for kind in ("pre", "post"):
            api.call("GET", route, novel_id=nid, kind=kind)
    api.call("GET", route, note="unknown kind", novel_id=LONG, kind="mid")
    env.snapshot()
