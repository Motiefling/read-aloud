from __future__ import annotations

from pydantic import BaseModel


class InternalApiSettings(BaseModel):
    """How the worker reaches the server's /internal endpoints (over Tailscale)."""
    base_url: str = "http://localhost:8800"
    request_timeout_seconds: float = 30.0


class CelerySettings(BaseModel):
    """Old worker only; removed with Celery at step 14."""
    broker_url: str = "redis://localhost:6379/0"
    result_backend: str = "redis://localhost:6379/0"
