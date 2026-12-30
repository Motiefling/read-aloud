"""How the worker is told to stop: Ctrl+C, Ctrl+Break, SIGTERM, or closing its window.

Windows needs two special cases:

- Python only runs a signal handler between bytecodes of the main thread, and on Windows a lock
  wait without a timeout never returns to it. So ``StopRequest.wait`` waits in short slices.
- Closing the window ends the process within about 5 seconds, whatever it is doing. There is no
  time for a normal shutdown, so ``on_window_close`` runs a quick cleanup from the console's own
  handler thread.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import threading
from typing import Callable

log = logging.getLogger(__name__)
SLICE_S = 0.5
CLOSE_EVENTS = (2, 5, 6)        # CTRL_CLOSE_EVENT, CTRL_LOGOFF_EVENT, CTRL_SHUTDOWN_EVENT


class StopRequest:
    """The first signal asks for a clean stop; a second one stops waiting for work in progress."""

    def __init__(self) -> None:
        self.stopping = threading.Event()
        self.hurry = threading.Event()

    def __call__(self, *_) -> None:
        (self.hurry if self.stopping.is_set() else self.stopping).set()

    def install(self) -> None:
        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):      # SIGBREAK (Ctrl+Break) exists on Windows only
            if hasattr(signal, name):
                signal.signal(getattr(signal, name), self)

    def wait(self) -> None:
        while not self.stopping.wait(SLICE_S):
            pass


_handlers: list = []            # Windows keeps only the pointer, so the callbacks must stay referenced


def on_window_close(cleanup: Callable[[], None]) -> bool:
    """Run ``cleanup`` when the console window closes, or at logoff or shutdown. It must return
    within a few seconds. Does nothing (False) outside Windows."""
    if sys.platform != "win32":
        return False
    # The Intel Fortran runtime in narration's libraries (loaded later, with the first chapter) installs
    # its own close handler, which aborts the process before ours runs. This turns it off.
    os.environ.setdefault("FOR_DISABLE_CONSOLE_CTRL_HANDLER", "1")
    import ctypes
    from ctypes import wintypes

    @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.DWORD)
    def handler(event: int) -> bool:
        if event in CLOSE_EVENTS:
            try:
                cleanup()
            except Exception:
                log.exception("cleanup on window close failed")
        return False            # let the other handlers (Python's own, for Ctrl+C) run too

    _handlers.append(handler)
    return bool(ctypes.windll.kernel32.SetConsoleCtrlHandler(handler, True))
