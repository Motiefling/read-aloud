"""The worker's view of the queue over HTTP (``/internal/v1``, contracts v1). Long-polls for
leases, so an idle worker costs one held request instead of busy polling."""

from __future__ import annotations

import httpx

from ...contracts.v1 import (Ack, ControlState, Heartbeat, Lease, LeaseBatch, LeaseRequest, SetGaming,
                             WorkerCapabilities, WorkerStatus, auth_headers)


class HttpWorkSource:
    def __init__(self, base_url: str, worker_id: str, *, timeout_s: float = 30.0, client: httpx.Client | None = None,
                 token: str | None = None) -> None:
        self.headers = auth_headers(token)                         # sent on every call (D13)
        self.base = base_url.rstrip("/") + "/internal/v1"
        self.worker_id = worker_id
        self.timeout_s = timeout_s
        self.client = client or httpx.Client(timeout=timeout_s)   # tests pass a TestClient

    def lease(self, pool: str, limit: int, wait_s: int, caps: WorkerCapabilities) -> list[Lease]:
        req = LeaseRequest(worker_id=self.worker_id, pool=pool, limit=limit, wait_s=wait_s, capabilities=caps)
        r = self.client.post(self.base + "/leases", json=req.model_dump(mode="json"), headers=self.headers, timeout=self.timeout_s + wait_s + 10)
        r.raise_for_status()
        return LeaseBatch.model_validate(r.json()).leases

    def heartbeat(self, lease_ids: list[str]) -> Ack:
        r = self.client.post(self.base + "/heartbeat",
                             json=Heartbeat(worker_id=self.worker_id, lease_ids=lease_ids).model_dump(mode="json"),
                             headers=self.headers)
        r.raise_for_status()
        return Ack.model_validate(r.json())

    def submit(self, result) -> Ack:
        r = self.client.post(self.base + "/results", json=result.model_dump(mode="json"), headers=self.headers)
        r.raise_for_status()
        return Ack.model_validate(r.json())

    def report(self, status: WorkerStatus) -> ControlState:
        r = self.client.post(self.base + "/control", json=status.model_dump(mode="json"), headers=self.headers)
        r.raise_for_status()
        return ControlState.model_validate(r.json())

    def set_gaming(self, setting: str) -> ControlState:
        r = self.client.put(self.base + "/control/gaming", json=SetGaming(gaming=setting).model_dump(mode="json"),
                            headers=self.headers)
        r.raise_for_status()
        return ControlState.model_validate(r.json())
