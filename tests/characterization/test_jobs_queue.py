"""Characterization: job retry/cancel and queue management.

Describes CURRENT behavior, including quirks.
"""

from .fixture_data import LONG, PAUSED, SHORT

JOB = "/api/jobs/{job_id}"


def test_retry_processing_job(env):
    api = env.api
    api.call("POST", JOB + "/retry", note="failed processing job", job_id="job-long-processing-failed")
    api.call("POST", JOB + "/retry", note="interrupted at startup",
             job_id="job-long-full-running")
    api.call("POST", JOB + "/retry", note="completed: not retryable", job_id="job-long-scrape-done")
    api.call("POST", JOB + "/retry", job_id="missing-job")
    env.snapshot()


def test_retry_scrape_job(env):
    api = env.api
    api.call("POST", JOB + "/retry", note="novel not queued", job_id="job-short-scrape-failed")
    api.call("POST", JOB + "/retry", note="novel already queued",
             job_id="job-paused-scrape-queued")
    env.snapshot()


def test_retry_check_updates_job(env):
    r = env.api.call("POST", JOB + "/retry", job_id="job-short-check-failed")
    job = r.json()["job_id"]
    env.wait_for(lambda: env.query("SELECT status FROM jobs WHERE id = ?", (job,))[0][0] != "running")
    env.snapshot()


def test_retry_job_for_deleted_novel(env):
    env.query("DELETE FROM novels WHERE id = ?", (SHORT,))
    env.mark_baseline()
    env.api.call("POST", JOB + "/retry", job_id="job-short-scrape-failed")
    env.snapshot()


def test_cancel_job(env):
    api = env.api
    api.call("DELETE", JOB, note="running job on queued novel", job_id="job-long-processing-running")
    api.call("DELETE", JOB, note="already completed", job_id="job-long-scrape-done")
    api.call("DELETE", JOB, note="already failed", job_id="job-short-check-failed")
    api.call("DELETE", JOB, note="cancelled job can be cancelled again",
             job_id="job-long-processing-running")
    api.call("DELETE", JOB, job_id="missing-job")
    api.call("GET", "/api/queue")
    env.snapshot()


def test_reorder_queue(env):
    api = env.api
    api.call("PUT", "/api/queue/reorder", json={"novel_ids": [PAUSED, LONG]})
    api.call("GET", "/api/queue")
    api.call("PUT", "/api/queue/reorder", note="partial list leaves duplicate positions",
             json={"novel_ids": [LONG]})
    api.call("GET", "/api/queue")
    api.call("PUT", "/api/queue/reorder", note="novel not in queue",
             json={"novel_ids": [LONG, SHORT]})
    api.call("GET", "/api/queue")
    env.snapshot()


def test_pause_resume(env):
    api = env.api
    for method, path, nid in (
        ("PUT", "/api/queue/{novel_id}/pause", LONG),
        ("PUT", "/api/queue/{novel_id}/pause", LONG),
        ("PUT", "/api/queue/{novel_id}/resume", LONG),
        ("PUT", "/api/queue/{novel_id}/resume", LONG),
        ("PUT", "/api/queue/{novel_id}/pause", SHORT),
        ("PUT", "/api/queue/{novel_id}/resume", SHORT),
        ("PUT", "/api/queue/{novel_id}/pause", "missing-novel"),
        ("PUT", "/api/queue/{novel_id}/resume", "missing-novel"),
    ):
        api.call(method, path, novel_id=nid)
    env.snapshot()


def test_remove_from_queue(env):
    api = env.api
    api.call("DELETE", "/api/queue/{novel_id}", note="deletes scraped and error chapters",
             novel_id=LONG)
    api.call("DELETE", "/api/queue/{novel_id}", note="not queued", novel_id=SHORT)
    api.call("DELETE", "/api/queue/{novel_id}", novel_id="missing-novel")
    api.call("GET", "/api/novels/{novel_id}/chapters", novel_id=LONG)
    env.snapshot()


def test_add_to_queue(env):
    api = env.api
    api.call("POST", "/api/queue/{novel_id}", note="no scraped chapters", novel_id=SHORT)
    env.query("UPDATE chapters SET status = 'scraped' WHERE id = 'ch-novel-short-0005'")
    api.call("POST", "/api/queue/{novel_id}", note="one scraped chapter", novel_id=SHORT)
    api.call("POST", "/api/queue/{novel_id}", note="already queued", novel_id=LONG)
    api.call("POST", "/api/queue/{novel_id}", novel_id="missing-novel")
    env.snapshot()
