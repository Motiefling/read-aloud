"""Bug 17 (found in phase 2a): restarting the server while a novel is being processed, then
pressing "Dismiss" on the interrupted job in the PWA, deletes every chapter that isn't
translated yet. This is how "Strongest Abandoned Young Master" lost chapters 944-2,392.

The chain, step by step (old app):
1. Restart: startup marks the running "processing" job ``interrupted``, but resets the
   novel from 'active' to 'queued', so the worker keeps processing it anyway.
2. The worker's next lease (``GET /internal/work/next``) finds no *running* job and makes a
   new one. The novel now has a stale interrupted job beside a live one.
3. The PWA lists the stale job with "Resume" and "Dismiss". Dismiss calls
   ``DELETE /api/jobs/{id}`` (no confirmation), the same route as Cancel, which removes the
   novel from the queue and runs ``DELETE FROM chapters WHERE status NOT IN ('audio_ready',
   'translated')``.

``run_scenario`` is shared with tests/compat/test_restart_dismiss.py, which runs the same
steps on the new app and expects every chapter to survive.
"""

from __future__ import annotations

from fastapi.testclient import TestClient

from . import fixture_data

NOVEL = fixture_data.LONG          # 45 chapters: 20 audio_ready, 8 translated, 13 scraped, 4 error


def _chapter_numbers(env) -> list[int]:
    r = env.client.get(f"/api/novels/{NOVEL}/chapters")
    assert r.status_code == 200
    return [c["chapter_number"] for c in r.json()]


def run_scenario(env) -> dict:
    before = _chapter_numbers(env)

    # 1. restart while the novel is being processed (seed_after_startup left it 'active' with
    #    a running job): leaving and re-entering the app's lifespan runs startup again
    with TestClient(env.client.app):
        pass

    # 2. the worker keeps going and asks for the next chapter
    assert env.client.get("/internal/work/next").status_code in (200, 204)

    # 3. the PWA shows the interrupted job; Alan presses "Dismiss" (DELETE /api/jobs/{id})
    jobs = env.client.get("/api/jobs").json()
    interrupted = [j for j in jobs if j["novel_id"] == NOVEL and j["status"] == "interrupted"]
    assert interrupted, "the restart should leave an interrupted job to dismiss"
    for j in interrupted:
        env.client.delete(f"/api/jobs/{j['id']}")

    after = _chapter_numbers(env)
    return {"before": before, "after": after, "lost": sorted(set(before) - set(after))}


def test_restart_then_dismiss_deletes_unfinished_chapters(env):
    """Old app: reproduces the loss (the 13 scraped and 4 error chapters are deleted)."""
    out = run_scenario(env)
    assert len(out["before"]) == 45
    assert out["lost"] == list(range(29, 46))
