"""Stopping the worker: signals, a vLLM start in progress, work in progress, and the stop command."""

import os
import re
import signal
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from readaloud.adapters.translation.vllm.server import VllmLaunch, VllmServer
from readaloud.apps.worker.engine_manager import EngineManager
from readaloud.apps.worker.stopping import StopRequest, on_window_close
from readaloud.apps.worker.worker import Worker
from readaloud.core.worker.gaming import GamingMode, VramAccount
from readaloud.core.worker.lifecycle import EngineLifecycle, EngineState


def _engines(server):
    return EngineManager(server, EngineLifecycle(), VramAccount(), GamingMode(threshold_mb=6000, resume_after_s=300),
                         read_vram=lambda: None, sleep=lambda s: None)


def _worker(engines):
    return Worker(source=None, engines=engines, engine=None, tts=SimpleNamespace(unload=lambda: None), data_dir=None,
                  vcfg=None, normalize=None, read_vram=lambda: None)


class Server:
    def __init__(self):
        self.calls = []

    def start(self):
        self.calls.append("start")

    def wait_ready(self, timeout_s=0):
        pass

    def cancel_start(self):
        self.calls.append("cancel")

    def stop(self):
        self.calls.append("stop")


def test_first_signal_stops_and_the_second_hurries():
    stop = StopRequest()
    stop(signal.SIGINT)
    assert stop.stopping.is_set() and not stop.hurry.is_set()
    stop(signal.SIGINT)
    assert stop.hurry.is_set()


@pytest.mark.parametrize("sig", ["CTRL_BREAK_EVENT" if sys.platform == "win32" else "SIGINT"])
def test_a_real_signal_ends_the_wait(sig):
    """In a child process, as the worker runs it. Windows can only send Ctrl+Break to one process."""
    code = ("from readaloud.apps.worker.stopping import StopRequest\n"
            "s = StopRequest(); s.install(); print('ready', flush=True); s.wait(); print('stopped', flush=True)")
    p = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True,
                         creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0))
    try:
        assert p.stdout.readline().strip() == "ready"
        os.kill(p.pid, getattr(signal, sig))
        out, _ = p.communicate(timeout=10)
    finally:
        p.kill()
    assert out.strip() == "stopped" and p.returncode == 0


@pytest.mark.skipif(sys.platform == "win32", reason="registers a real console handler there")
def test_window_close_handler_is_windows_only():
    assert on_window_close(lambda: None) is False


def test_closing_cancels_a_vllm_start_in_progress(tmp_path, monkeypatch):
    server = VllmServer(VllmLaunch(model_id="m"), tmp_path / "vllm.log")
    stopped = []
    monkeypatch.setattr(server, "start", lambda: None)
    monkeypatch.setattr(server, "healthy", lambda: False)       # still loading, for ever
    monkeypatch.setattr(server, "stop", lambda: stopped.append(True))
    engines, result = _engines(server), []
    t = threading.Thread(target=lambda: result.append(engines.ensure_awake()), daemon=True)
    t.start()
    while engines.lc.state is not EngineState.STARTING:
        time.sleep(0.01)
    engines.shutdown()                                          # would block on the start otherwise
    t.join(5)
    assert result == [False] and stopped and engines.lc.state is EngineState.STOPPED


def test_a_closing_engine_manager_starts_nothing():
    server = Server()
    engines = _engines(server)
    engines.close()
    assert engines.ensure_awake() is False
    assert "start" not in server.calls


def test_shutdown_lets_work_in_progress_finish_before_stopping_vllm():
    server = Server()
    engines = _engines(server)
    assert engines.ensure_awake()
    w = _worker(engines)
    w.active["lease"] = "translate"
    seen = []

    def finish():
        time.sleep(0.5)
        seen.append(list(server.calls))
        w._done("lease")
    threading.Thread(target=finish, daemon=True).start()
    w.shutdown(join_s=10)
    assert "stop" not in seen[0]
    assert server.calls[-1] == "stop" and w.stop.is_set()


def test_a_second_signal_skips_the_wait():
    server, hurry = Server(), threading.Event()
    engines = _engines(server)
    engines.ensure_awake()
    w = _worker(engines)
    w.active["lease"] = "render"                                # never finishes
    threading.Timer(0.3, hurry.set).start()
    t0 = time.monotonic()
    w.shutdown(join_s=60, hurry=hurry)
    assert time.monotonic() - t0 < 10 and server.calls[-1] == "stop"


def test_an_idle_worker_does_not_wait_for_its_long_polls():
    w = _worker(_engines(Server()))
    w.threads = [threading.Thread(target=time.sleep, args=(30,), daemon=True)]
    w.threads[0].start()
    t0 = time.monotonic()
    w.shutdown(join_s=60)
    assert time.monotonic() - t0 < 5


def test_the_stop_command_matches_only_our_vllm(tmp_path):
    server = VllmServer(VllmLaunch(model_id="Qwen/m", port=18000), tmp_path / "vllm.log")
    command = server.stop_command()
    pattern = re.search(r"pkill -INT -f '([^']*)'", command).group(1)
    ours = server.command().split("exec ")[1]
    assert re.search(pattern, ours)
    assert not re.search(pattern, ours.replace("--port 18000", "--port 8000"))
    assert not re.search(pattern, command)                      # nor the shell that runs it
    assert "$" not in command
