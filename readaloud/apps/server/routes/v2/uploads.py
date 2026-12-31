"""/api/v2 uploads: add a book from a file."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool

from .....core.ports.document import DocumentError
from ...uploads import add_file
from .schemas import UploadedOut, UploadsOut
from .works import deps, user

router = APIRouter()


@router.get("/uploads", response_model=UploadsOut, summary="Which files can be added, and how big they may be")
def what_can_be_uploaded(http: Request):
    user(http)
    d = deps(http)
    return {"extensions": [e for r in d.document_readers for e in r.extensions], "max_mb": d.uploads.max_mb}


@router.post("/uploads", response_model=UploadedOut, summary="Add a book from a file",
             description="The body is the file itself. The book goes on the caller's shelf and into the queue, and only the "
                         "caller sees it unless `share` is true. A file that is already there (their own, or one in the "
                         "catalog) only goes on the shelf. 422: the file can't be read, with the reason in words.",
             openapi_extra={"requestBody": {"required": True, "content": {"application/octet-stream": {
                 "schema": {"type": "string", "format": "binary"}}}}})
async def upload(http: Request, name: str = Query("", max_length=500, description="the file's name, used when the file has no title"),
                 share: bool = Query(False, description="true: everyone can see it in the catalog")):
    d, uid = deps(http), user(http)
    limit = d.uploads.max_mb * 1_000_000
    data = bytearray()
    async for chunk in http.stream():
        data += chunk
        if len(data) > limit:
            raise HTTPException(413, f"This file is bigger than {d.uploads.max_mb} MB.")
    try:
        added = await run_in_threadpool(add_file, d, uid, bytes(data), name, share=share)
    except DocumentError as e:
        raise HTTPException(422, str(e)) from None
    d.wake()
    return {"work_id": added.work_id, "known": added.known}
