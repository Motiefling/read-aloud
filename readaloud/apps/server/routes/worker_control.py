"""Gaming-mode control (decision F) on the server, so any client can reach it.

    POST /internal/v1/control         worker -> server: WorkerStatus; returns ControlState
    PUT  /internal/v1/control/gaming  the `gaming` command on Port's PC: SetGaming
    GET  /api/worker                  for the PWA (redesign): ControlState
    PUT  /api/worker/gaming           for the PWA (redesign): SetGaming

The setting lives in server memory: a server restart goes back to 'auto' (on purpose: a
forgotten "on" shouldn't stop the queue forever). The worker polls every few seconds and
applies it; 'auto' leaves the decision to its VRAM trigger.
"""

from __future__ import annotations

from fastapi import APIRouter, Request

from ....contracts.v1 import ControlState, SetGaming, WorkerStatus
from .compat.common import deps

internal_router = APIRouter()
api_router = APIRouter()


def _state(request: Request) -> ControlState:
    c = deps(request).control
    return ControlState(gaming=c["gaming"], workers=list(c["workers"].values()))


@internal_router.post("")
def worker_report(status: WorkerStatus, request: Request):
    d = deps(request)
    d.control["workers"][status.worker_id] = status
    d.control.setdefault("seen", {})[status.worker_id] = d.clock.now()      # GET /api/v2/worker says when it goes quiet
    return _state(request).model_dump(mode="json")


@internal_router.get("")
def control_state(request: Request):
    return _state(request).model_dump(mode="json")


@internal_router.put("/gaming")
def set_gaming_internal(body: SetGaming, request: Request):
    deps(request).control["gaming"] = body.gaming
    return _state(request).model_dump(mode="json")


@api_router.get("")
def get_worker(request: Request):
    return _state(request).model_dump(mode="json")


@api_router.put("/gaming")
def set_gaming(body: SetGaming, request: Request):
    deps(request).control["gaming"] = body.gaming
    return _state(request).model_dump(mode="json")
