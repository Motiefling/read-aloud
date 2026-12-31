"""Reading a scan: the text is recognized on pictures of the pages (OCR), with the Tesseract that is built into PyMuPDF.
Only its language data has to be there (``eng.traineddata``, 4 MB); no program is installed.

It takes seconds a page and PyMuPDF lets nothing else in its process run meanwhile, so it runs in one of its own, with
low priority. It gets a line of settings and the file, and answers in lines of JSON: the pages done, then the document.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from dataclasses import asdict
from pathlib import Path
from typing import Callable

from ....base.config import PdfSettings
from ....core.ports.document import Document, DocumentError, DocumentSection, Stopped

LANGUAGE = "eng"
_PLACES = ("/usr/share/tesseract-ocr/5/tessdata", "/usr/share/tesseract-ocr/4.00/tessdata", "/usr/share/tessdata")
_ROOT = Path(__file__).resolve().parents[4]


def language_data(cfg: PdfSettings) -> str | None:
    """The folder with the language data: the configured one, or where Linux distributions put it."""
    for place in ([cfg.ocr_data] if cfg.ocr_data else _PLACES):
        folder = Path(place) if Path(place).is_absolute() else _ROOT / place
        if (folder / f"{LANGUAGE}.traineddata").is_file():
            return str(folder)
    return None


def read_apart(data: bytes, pages: frozenset[int] | None, cfg: PdfSettings, chapter_chars: int,
               progress: Callable[[int, int], None], stop: threading.Event) -> Document:
    settings = {"cfg": cfg.model_dump(), "chapter_chars": chapter_chars, "pages": sorted(pages) if pages else None,
                "ocr_data": language_data(cfg)}
    child = subprocess.Popen([sys.executable, "-m", __name__], cwd=_ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             env={**os.environ, "OMP_THREAD_LIMIT": "1", "PYTHONPATH": str(_ROOT), "PYTHONIOENCODING": "utf-8"})
    over = threading.Event()

    def watch() -> None:
        while not over.wait(0.5):
            if stop.is_set():
                child.kill()
                return
    threading.Thread(target=watch, daemon=True).start()
    try:
        try:
            child.stdin.write(json.dumps(settings).encode() + b"\n" + data)
            child.stdin.close()
        except BrokenPipeError:
            pass                              # it ended early; what it said, or its exit code, tells why
        for line in child.stdout:
            said = json.loads(line)
            if "done" in said:
                progress(said["done"], said["of"])
            elif "error" in said:
                raise DocumentError(said["error"])
            else:
                doc = said["document"]
                return Document(**{**doc, "sections": tuple(DocumentSection(tuple(s["paragraphs"]), s["title"]) for s in doc["sections"])})
        if stop.is_set():
            raise Stopped()
        raise RuntimeError(f"reading the scan ended with code {child.wait()}")
    finally:
        over.set()
        child.kill()
        child.wait()
        child.stdout.close()


def main() -> None:
    from .reader import PdfReader
    if hasattr(os, "nice"):
        os.nice(10)
    settings = json.loads(sys.stdin.buffer.readline())
    data = sys.stdin.buffer.read()

    def say(**what) -> None:
        print(json.dumps(what), flush=True)
    reader = PdfReader(PdfSettings(**settings["cfg"]), settings["chapter_chars"])
    try:
        doc = reader.read_pictures(data, settings["pages"], settings["ocr_data"], lambda done, of: say(done=done, of=of))
    except DocumentError as e:
        say(error=str(e))
        return
    say(document={**asdict(doc), "cover": None})


if __name__ == "__main__":
    main()
