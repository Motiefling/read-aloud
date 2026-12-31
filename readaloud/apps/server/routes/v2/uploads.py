"""/api/v2 uploads: add a book from a file."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool

from .....core.ports.document import DocumentError
from ...uploads import add_file, look_into
from .schemas import FileContents, UploadedOut, UploadsOut
from .works import deps, user

router = APIRouter()


@router.get("/uploads", response_model=UploadsOut, summary="Which files can be added, and how big they may be")
def what_can_be_uploaded(http: Request):
    user(http)
    d = deps(http)
    return {"extensions": [e for r in d.document_readers for e in r.extensions], "max_mb": d.uploads.max_mb}


_FILE = {"requestBody": {"required": True, "content": {"application/octet-stream": {"schema": {"type": "string", "format": "binary"}}}}}


async def _file(http: Request, max_mb: int) -> bytes:
    data = bytearray()
    async for chunk in http.stream():
        data += chunk
        if len(data) > max_mb * 1_000_000:
            raise HTTPException(413, f"This file is bigger than {max_mb} MB.")
    return bytes(data)


@router.post("/uploads/contents", response_model=FileContents, summary="What is in a file, to choose a part of it",
             description="The body is the file itself. Nothing is stored. 422: the file can't be read, with the reason in words.",
             openapi_extra=_FILE)
async def contents(http: Request, name: str = Query("", max_length=500)):
    d = deps(http)
    user(http)
    data = await _file(http, d.uploads.max_mb)
    try:
        found = await run_in_threadpool(look_into, d, data, name)
    except DocumentError as e:
        raise HTTPException(422, str(e)) from None
    return {"title": found.title, "pages": found.pages, "chapters": [
        {"number": i, "title": c.title, "characters": sum(map(len, c.paragraphs))} for i, c in enumerate(found.chapters, 1)], "scan": not found.chapters}


@router.post("/uploads", response_model=UploadedOut, response_model_exclude_none=True, summary="Add a book from a file",
             description="The body is the file itself. The book goes on the caller's shelf and into the queue, and only the "
                         "caller sees it unless `share` is true. A file that is already there (their own, or one in the "
                         "catalog) only goes on the shelf. 422: the file can't be read, with the reason in words.",
             openapi_extra=_FILE)
async def upload(http: Request, name: str = Query("", max_length=500, description="the file's name, used when the file has no title"),
                 share: bool = Query(False, description="true: everyone can see it in the catalog"),
                 pages: str = Query("", max_length=2000, description='only these pages of a file that has them, like "47-90, 120"'),
                 chapters: str = Query("", max_length=2000, description="or only these chapters, by the numbers `/uploads/contents` gives")):
    d, uid = deps(http), user(http)
    data = await _file(http, d.uploads.max_mb)
    try:
        added = await run_in_threadpool(add_file, d, uid, data, name, share=share, pages=pages, chapters=chapters)
    except DocumentError as e:
        raise HTTPException(422, str(e)) from None
    d.wake()
    return {"work_id": added.work_id, "known": added.known, "scan_pages": added.scan_pages or None}
