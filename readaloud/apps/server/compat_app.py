"""The API server on the new core, serving today's URLs (the compatibility layer).

    create_app(deps)       the FastAPI app; tests pass their own ``ServerDeps``
    build_deps(settings)   real dependencies from config

Routes: /api/* and the old /internal/* reimplemented on the repository (routes/compat),
plus /internal/v1 (step 8). The voice list, voice selection and the websocket touch no database, so
the old routers are mounted unchanged until their own step (the voice-select bug 7 stays with them);
voice previews are already new (routes/compat/voices.py).
Not deployed yet: production still runs ``app/``. Background scraping arrives with the
acquire pool (step 9); until then ``scrape_and_store`` is not wired.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from ...adapters.persistence.sqlite import SqliteStore
from ...adapters.persistence.sqlite.connection import SqliteTuning
from ...adapters.storage.datadir import DataDirStore
from ...base.config import Settings
from ...base.config.loader import PROJECT_ROOT
from ...adapters.identity.tailscale import HEADER, TailscaleIdentity
from ...base.models import VoicePreset
from ...contracts.v1 import token_matches
from ...core.ports.identity import LoginRequired
from ...core.validation import ValidationConfig
from ...adapters.documents.registry import document_readers
from .deps import ServerDeps
from .routes import internal_v1, v2, worker_control
from .routes.compat.visibility import only_visible
from .routes.compat import chapters, internal, jobs, me, notes, novels, queue, replacements, voices

log = logging.getLogger(__name__)
RESTART_STEP = "Server restarted — waiting for you to resume"
LOGIN_REQUIRED_MESSAGE = (f"Not signed in: no {HEADER} header. This server only accepts requests that come "
                          "through Tailscale (open it at its tailnet address, not by IP or localhost).")


def run_startup(d: ServerDeps) -> dict[str, int]:
    """What the old startup did, on the new state: running/queued whole-novel jobs become
    interrupted, works marked active or scraping go back to plain queued, and leased jobs
    return to pending. Novel status needs no rewrite: it is derived (phase 0 bug 5, fixed)."""
    now = d.now()
    with d.store.session() as s:
        interrupted = s.compat.interrupt_running(RESTART_STEP, now)
        touched = 0
        for st in s.compat.states().values():
            if st.queue_activity in ("active", "scraping"):
                s.works.touch_work(st.work_id, now)
                touched += 1
        s.compat.clear_activity("active")
        s.compat.clear_activity("scraping")
        released = s.queue.release_all_leases(now)
    log.info("startup: %d jobs interrupted, %d works reset to queued, %d leases released",
             interrupted, touched, released)
    return {"interrupted": interrupted, "reset": touched, "released": released}


def create_app(d: ServerDeps, *, run_startup_hook: bool = True, pwa_dir: Path | None = None,
               preview_dir: Path | None = None, run_acquire_pool: bool = True) -> FastAPI:
    """``pwa_dir`` is the frontend at /; ``preview_dir``, if given, is a second one at /new/ (D25)."""
    from app.api.settings import router as settings_router      # no DB access; moves in its own step
    from app.api.websocket import router as websocket_router

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if run_startup_hook:
            run_startup(d)
        task = None
        if d.acquire_source is not None and run_acquire_pool:   # step 9: chapters are fetched in this process
            import asyncio
            from .acquire_pool import AcquirePool
            pool = AcquirePool(d, d.acquire_source, delay_s=d.acquire_delay_s)
            d.acquire_wake = pool.wakeup.set
            task = asyncio.create_task(pool.run_forever())
        yield
        if task is not None:
            pool.stopping = True
            pool.wakeup.set()
            task.cancel()

    app = FastAPI(title="Light Novel Audiobook Server", description="Converts Chinese light novels into English audiobooks.",
                  version="0.2.0", lifespan=lifespan)
    app.state.deps = d

    @app.middleware("http")
    async def require_login(request: Request, call_next):
        """Decision D: with ``require_login`` on, /api refuses callers without a Tailscale login.
        The PWA's static files and /internal (the worker, a machine) are not user requests."""
        if request.url.path.startswith("/api") and d.identity.require_login                 and not d.identity.has_login(request.headers):
            return JSONResponse(status_code=401, content={"detail": LOGIN_REQUIRED_MESSAGE})
        return await call_next(request)

    @app.middleware("http")
    async def require_worker_token(request: Request, call_next):
        """D13: /internal is for the worker. With a token configured, every request must carry it
        (constant-time compare); production refuses to start without one (startup_checks)."""
        if request.url.path.startswith("/internal") and d.internal_token \
                and not token_matches(request.headers.get("authorization"), d.internal_token):
            return JSONResponse(status_code=401, content={"detail": "missing or wrong worker token"})
        return await call_next(request)

    @app.exception_handler(LoginRequired)
    async def login_required(request: Request, exc: LoginRequired):
        return JSONResponse(status_code=401, content={"detail": LOGIN_REQUIRED_MESSAGE})

    @app.middleware("http")
    async def revalidate_app_files(request: Request, call_next):
        response = await call_next(request)
        if not request.url.path.startswith(("/api", "/internal", "/ws")):
            response.headers.setdefault("Cache-Control", "no-cache")
        return response

    seen = [Depends(only_visible)]            # another user's private book answers 404 (D12)
    app.include_router(novels.router, prefix="/api/novels", tags=["novels"], dependencies=seen)
    app.include_router(chapters.router, prefix="/api/novels", tags=["chapters"], dependencies=seen)
    app.include_router(jobs.router, prefix="/api/jobs", tags=["jobs"], dependencies=seen)
    app.include_router(replacements.router, prefix="/api", tags=["replacements"], dependencies=seen)
    # Before the old settings router, whose preview route needs Kokoro in this process (D20).
    app.include_router(voices.router, prefix="/api/settings", tags=["settings"])
    app.include_router(settings_router, prefix="/api/settings", tags=["settings"])
    app.include_router(queue.router, prefix="/api/queue", tags=["queue"], dependencies=seen)
    app.include_router(me.router, prefix="/api/me", tags=["me"], dependencies=seen)
    app.include_router(notes.router, prefix="/api", tags=["notes"], dependencies=seen)
    app.include_router(worker_control.internal_router, prefix="/internal/v1/control", tags=["internal v1"])
    app.include_router(internal_v1.router, prefix="/internal/v1", tags=["internal v1"])
    app.include_router(worker_control.api_router, prefix="/api/worker", tags=["worker"])
    app.include_router(v2.router, prefix="/api/v2", tags=["v2"])
    app.include_router(internal.router, prefix="/internal", tags=["internal"])
    app.include_router(websocket_router, tags=["websocket"])

    if preview_dir is not None:
        # its addresses are relative, so they need the slash
        app.add_api_route("/new", lambda: RedirectResponse("/new/"), include_in_schema=False)
        app.mount("/new", StaticFiles(directory=str(preview_dir), html=True), name="preview")
    pwa = pwa_dir if pwa_dir is not None else PROJECT_ROOT / "pwa"
    if pwa.exists():
        app.mount("/", StaticFiles(directory=str(pwa), html=True), name="pwa")
    return app


def build_deps(settings: Settings) -> ServerDeps:
    """Real dependencies. The voice for renders comes from the old app's live settings object,
    which the (old) voice-select route mutates."""
    from .startup_checks import run_startup_checks
    run_startup_checks(settings)          # refuses a missing, unmigrated or (in production) relative database
    from app.config import settings as old_settings
    from app.pipeline import scraper
    from app.queue_signal import notify_queue_changed

    async def check_for_updates(url: str) -> bool:
        return await scraper.check_for_updates(url)

    def render_preset() -> VoicePreset:
        t = old_settings.tts
        return VoicePreset.single(t.voice, t.engine, t.speed, legacy=True)

    def acquire_source(url: str):
        from ...adapters.sources.registry import source_for
        from .legacy_source import LegacyScraperSource
        return source_for(url, settings.scraper, fallback=LegacyScraperSource)

    profile = settings.active_model()
    translate_config = {"translate_stage": settings.translate_stage.model_dump(),
                        "model": profile.model_dump() if profile else None}
    tuning = SqliteTuning(settings.database.cache_mb, settings.database.mmap_mb)
    return ServerDeps(store=SqliteStore(settings.database_path(), tuning), files=DataDirStore(settings.data_dir()),
                      render_preset=render_preset, wake=notify_queue_changed, check_for_updates=check_for_updates,
                      identity=TailscaleIdentity(require_login=settings.server.require_login),
                      validation=ValidationConfig(**settings.validation.model_dump()),
                      acquire_source=acquire_source, acquire_delay_s=settings.scraper.request_delay_seconds,
                      lease_seconds=dict(settings.queue.lease_seconds), max_attempts=settings.queue.max_attempts,
                      long_poll_max_seconds=settings.queue.long_poll_max_seconds, translate_config=translate_config,
                      internal_token=settings.internal_api.token or None,
                      worker_offline_after_s=settings.queue.worker_offline_after_s,
                      site_aliases=settings.scraper.alias_map(), sites=list(settings.scraper.sites),
                      uploads=settings.uploads, document_readers=document_readers(settings.uploads))
