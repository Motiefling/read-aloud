"""The new worker's loops against the real server app (migrated characterization fixture), with
a fake translation engine, fake TTS and a fake vLLM process: no GPU. Checks the whole path:
translate lease -> translate stage -> validate gate -> render lease -> MP3 + alignment file ->
the old API reports audio_ready; and gaming mode pausing and resuming the engine."""

import json
import time

import numpy as np
from fastapi.testclient import TestClient

from readaloud.adapters.persistence.sqlite import SqliteStore
from readaloud.adapters.persistence.sqlite.migrator import migrate
from readaloud.adapters.storage.datadir import DataDirStore
from readaloud.apps.server.compat_app import create_app
from readaloud.apps.server.deps import ServerDeps
from readaloud.apps.server.routes.compat.common import section_status
from readaloud.apps.worker.engine_manager import EngineManager
from readaloud.apps.worker.source_http import HttpWorkSource
from readaloud.apps.worker.worker import Worker
from readaloud.base.models import VoicePreset
from readaloud.core.ports.tts import SentenceAudio, TTSCapabilities
from readaloud.core.validation import ValidationConfig
from readaloud.core.worker.gaming import GamingMode, VramAccount
from readaloud.core.worker.lifecycle import EngineLifecycle
from tests.characterization import fixture_data
from tests.unit.core.test_translate_stage import FakeEngine

from .conftest import IMPORT_OPTIONS, _old_schema_db

QUEUED = [f"ch-novel-long-{n:04d}" for n in range(29, 42)]   # 13 scraped chapters


class FakeServer:
    base_url = "http://fake"
    token_block_loaded = True

    def __init__(self, vram):
        self.vram, self.calls = vram, []

    def start(self):
        self.calls.append("start"); self.vram["used"] += 19000

    def wait_ready(self, timeout_s=0):
        pass

    def sleep(self, level=1):
        self.calls.append("sleep"); self.vram["used"] -= 17800

    def wake(self):
        self.calls.append("wake"); self.vram["used"] += 17800

    def stop(self):
        self.calls.append("stop")


class FakeTTS:
    id = "fake-tts"
    capabilities = TTSCapabilities(sample_rate=24000)
    loaded = True

    def version(self):
        return "test"

    def synthesize(self, text, preset):
        n = int(24000 * max(0.2, len(text) / 60))
        return SentenceAudio(np.sin(np.linspace(0, 400, n)).astype(np.float32) * 0.3, 24000)

    def unload(self):
        self.loaded = False


def _server(tmp_path):
    db, data = tmp_path / "a.db", tmp_path / "data"
    _old_schema_db(db)
    data.mkdir()
    fixture_data.seed(db, data)
    migrate(db, now="2026-01-01 00:00:00", options=IMPORT_OPTIONS)
    deps = ServerDeps(store=SqliteStore(db), files=DataDirStore(data),
                      render_preset=lambda: VoicePreset.single("af_bella", "kokoro", legacy=True),
                      translate_config={"model": {"prompt_template": "numbered_v1", "chunk_chars": 800}})
    return deps, data


def _worker(client, data, vram, engine=None, render_loops=1, tts_cls=None):
    gaming = GamingMode(threshold_mb=6000, resume_after_s=1)
    server = FakeServer(vram)
    engines = EngineManager(server, EngineLifecycle(sleep_after_s=3600, stop_after_s=7200), VramAccount(), gaming,
                            read_vram=lambda: vram["used"])
    engines._measured.__func__  # noqa: B018 (real method; after_wait_s sleeps are short below)
    w = Worker(source=HttpWorkSource("", "test-worker", client=client), engines=engines, engine=engine or FakeEngine(),
               tts=(tts_cls or FakeTTS)(), extra_tts=tuple((tts_cls or FakeTTS)() for _ in range(render_loops - 1)),
               data_dir=data, vcfg=ValidationConfig(), normalize=None, read_vram=lambda: vram["used"],
               lease_limit=8, long_poll_s=1, heartbeat_s=30, poll_s=0.2)
    return w, server


class SlowTTS(FakeTTS):
    """Records which engine instance is synthesizing, and when, to see loops overlap and stop."""
    log: list = []

    def __init__(self):
        self.loaded = True

    def synthesize(self, text, preset):
        self.loaded = True
        SlowTTS.log.append((time.monotonic(), id(self)))
        time.sleep(0.02)
        return super().synthesize(text, preset)


def test_render_loops_run_side_by_side_and_gaming_mode_pauses_every_loop(tmp_path, monkeypatch):
    monkeypatch.setattr("readaloud.apps.worker.engine_manager.time.sleep", lambda s: None)
    SlowTTS.log = []
    deps, data = _server(tmp_path)
    vram = {"used": 2800}
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none")) as client:
        w, server = _worker(client, data, vram, render_loops=3, tts_cls=SlowTTS)
        assert len(w.render_engines) == 3
        w.run()
        try:
            names = {t.name for t in w.threads}
            assert {"render_loop_0", "render_loop_1", "render_loop_2"} <= names
            assert _wait(lambda: len({e for _, e in SlowTTS.log}) >= 2, 60)   # several engines got work
            vram["used"] += 9000                                              # a game starts
            assert _wait(lambda: w.gaming.paused, 10)
            assert _wait(lambda: not w._busy("render"), 30)                   # leased renders finish
            assert _wait(lambda: not any(e.loaded for e in w.render_engines), 40), ([e.loaded for e in w.render_engines], w.active, w.status_log[-3:])   # every engine unloaded
            n = len(SlowTTS.log)
            time.sleep(2.5)                                                   # > long poll: no loop leases
            assert len(SlowTTS.log) == n
            assert not w._busy("render")
            vram["used"] -= 9000
            assert _wait(lambda: not w.gaming.paused, 40)   # settle window after vLLM sleeps + slow ticks
        finally:
            w.shutdown()


def _wait(pred, timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if pred():
            return True
        time.sleep(0.2)
    return False


def test_worker_translates_validates_renders_and_writes_alignment(tmp_path, monkeypatch):
    monkeypatch.setattr("readaloud.apps.worker.engine_manager.time.sleep", lambda s: None)
    deps, data = _server(tmp_path)
    vram = {"used": 2800}
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none")) as client:
        w, server = _worker(client, data, vram)
        w.run()
        try:
            def all_ready():
                with deps.store.session() as s:
                    return all(section_status(s, sid) == "audio_ready" for sid in QUEUED)
            assert _wait(all_ready), w.stats
        finally:
            w.shutdown()
        assert server.calls[0] == "start"
        with deps.store.session() as s:
            r = s.works.latest_render("ch-novel-long-0029")
            assert r.alignment.value == "full"
            assert s.works.stage_record("ch-novel-long-0029", "validate").state.value == "done"
        align = json.loads((data / r.audio_key.replace(".mp3", ".align.json")).read_text(encoding="utf-8"))
        assert align["sentences"][0]["start_s"] == 0 and abs(align["sentences"][-1]["end_s"] - align["duration_s"]) < 0.02
        assert (data / r.audio_key).stat().st_size == r.bytes
        st = client.get("/api/worker", headers={"Tailscale-User-Login": "port@example.com"}).json()
        assert st["workers"][0]["worker_id"] == "test-worker"


def test_gaming_mode_pauses_leasing_and_sleeps_the_engine_then_resumes(tmp_path, monkeypatch):
    monkeypatch.setattr("readaloud.apps.worker.engine_manager.time.sleep", lambda s: None)
    deps, data = _server(tmp_path)
    vram = {"used": 2800}
    with TestClient(create_app(deps, run_startup_hook=False, pwa_dir=tmp_path / "none")) as client:
        w, server = _worker(client, data, vram)
        w.run()
        try:
            assert _wait(lambda: "start" in server.calls)
            assert _wait(lambda: w.stats["translated"] >= 1)
            vram["used"] += 9000                                    # a game takes 9 GB
            assert _wait(lambda: w.gaming.paused, 10)
            assert _wait(lambda: "sleep" in server.calls, 20)
            assert w.tts.loaded is False                            # narration paused too
            paused_at = (w.stats["translated"], w.stats["rendered"])
            time.sleep(1.5)
            assert (w.stats["translated"], w.stats["rendered"]) == paused_at or not w.active
            vram["used"] -= 9000                                    # game closed
            assert _wait(lambda: not w.gaming.paused, 15)
            # manual toggle through the server, as the `gaming on` command does
            client.put("/internal/v1/control/gaming", json={"contract": "v1", "gaming": "on"})
            assert _wait(lambda: w.gaming.paused and w.gaming.reason == "manual", 10)
            client.put("/internal/v1/control/gaming", json={"contract": "v1", "gaming": "auto"})
            assert _wait(lambda: not w.gaming.paused, 10)
        finally:
            w.shutdown()
