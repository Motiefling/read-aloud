"""Sends a chapter in the form players can seek in exactly (``core.ports.audio``): a header worked out from the stored
file, then the stored file itself, with byte ranges over the two together. Players ask for many small ranges of one
chapter, so the last headers are kept."""

from __future__ import annotations

import re
import threading
from collections import OrderedDict
from pathlib import Path

from fastapi import Request
from fastapi.responses import FileResponse, Response, StreamingResponse

from ...core.ports.audio import SeekableAudio, SeekableFile

_KEEP = 16                     # headers, up to about 1 MB each
_PIECE = 256 * 1024
_RANGE = re.compile(r"bytes=(\d*)-(\d*)")


class SeekableFiles:
    def __init__(self, audio: SeekableAudio) -> None:
        self.audio = audio
        self._known: OrderedDict[tuple, SeekableFile | None] = OrderedDict()
        self._lock = threading.Lock()

    def _describe(self, path: Path, key: tuple) -> SeekableFile | None:
        with self._lock:
            if key in self._known:
                self._known.move_to_end(key)
                return self._known[key]
        found = self.audio.describe(path)
        with self._lock:
            self._known[key] = found
            while len(self._known) > _KEEP:
                self._known.popitem(last=False)
        return found

    def response(self, request: Request, path: Path) -> Response:
        stat = path.stat()
        key = (str(path), stat.st_mtime_ns, stat.st_size)
        file = self._describe(path, key)
        if file is None:
            return FileResponse(str(path), media_type="audio/mpeg")
        total = len(file.head) + file.length
        tag = f'"mp4-{stat.st_mtime_ns:x}-{stat.st_size:x}"'
        headers = {"Accept-Ranges": "bytes", "ETag": tag}
        asked = _RANGE.fullmatch(request.headers.get("range", "").strip())
        if asked is None or asked[0] == "bytes=-" or request.headers.get("if-range", tag) != tag:
            return StreamingResponse(_bytes(path, file, 0, total), media_type=file.media_type,
                                     headers={**headers, "Content-Length": str(total)})
        first, last = asked[1], asked[2]
        start = int(first) if first else max(0, total - int(last))
        end = min(total, int(last) + 1) if first and last else total
        if start >= end:
            return Response(status_code=416, headers={**headers, "Content-Range": f"bytes */{total}"})
        return StreamingResponse(_bytes(path, file, start, end), status_code=206, media_type=file.media_type, headers={
            **headers, "Content-Length": str(end - start), "Content-Range": f"bytes {start}-{end - 1}/{total}"})


def _bytes(path: Path, file: SeekableFile, start: int, end: int):
    if start < len(file.head):
        yield file.head[start:end]
        start = len(file.head)
    if start >= end:
        return
    with path.open("rb") as f:
        f.seek(file.start + start - len(file.head))
        left = end - start
        while left and (piece := f.read(min(_PIECE, left))):
            left -= len(piece)
            yield piece
