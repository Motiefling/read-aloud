"""/api/v2 worker (read only): is anything being translated and narrated right now, and if not, why.

``GET /api/worker`` repeats each worker's last report for as long as the server runs, so a PC that was
switched off still looks busy there. This one goes by when the report came in."""

from __future__ import annotations

from fastapi import APIRouter, Request

from .schemas import WorkerOut
from .works import deps, user

router = APIRouter()


@router.get("/worker", response_model=WorkerOut, summary="Whether the worker is on, and what it is doing")
def get_worker(http: Request):
    user(http)
    d = deps(http)
    seen, now = d.control.get("seen", {}), d.clock.now()
    ages = {worker_id: max(0, int((now - at).total_seconds())) for worker_id, at in seen.items()}
    if not ages:
        return {"state": "unknown"}
    out = {"last_seen_s": min(ages.values())}
    on = [d.control["workers"][w] for w, age in ages.items() if age <= d.worker_offline_after_s]
    if not on:
        return {**out, "state": "offline"}
    awake = [w for w in on if not w.paused]
    if not awake:
        return {**out, "state": "paused", "reason": on[0].reason}
    return {**out, "state": "working" if any(w.active_leases for w in awake) else "idle"}
