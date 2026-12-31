from __future__ import annotations

from pydantic import BaseModel


class QueueSettings(BaseModel):
    """Lease rules (proposal section 8)."""
    lease_seconds: dict[str, int] = {"acquire": 300, "translate": 600, "render": 600}
    heartbeat_seconds: int = 30
    max_attempts: int = 3
    long_poll_max_seconds: int = 30
    worker_offline_after_s: int = 60           # no report for this long: the app says the worker is off
