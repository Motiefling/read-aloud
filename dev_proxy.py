import argparse
import asyncio
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import uvicorn
import websockets
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from starlette.background import BackgroundTask

ROOT = Path(__file__).resolve().parent

HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
}
DROPPED_REQUEST_HEADERS = HOP_BY_HOP | {
    "host",
    "accept-encoding",
    "content-length",
    "origin",
    "referer",
}
PROXY_METHODS = ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]


def websocket_base(upstream: str) -> str:
    parts = urlsplit(upstream)
    scheme = "wss" if parts.scheme == "https" else "ws"
    return f"{scheme}://{parts.netloc}"


def build_app(upstream: str, frontend: Path) -> FastAPI:
    client = httpx.AsyncClient(
        base_url=upstream,
        timeout=httpx.Timeout(30.0, read=None),
        follow_redirects=False,
    )
    ws_base = websocket_base(upstream)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        yield
        await client.aclose()

    app = FastAPI(lifespan=lifespan)

    @app.middleware("http")
    async def no_cache_for_local_files(request: Request, call_next):
        response = await call_next(request)
        if not request.url.path.startswith("/api"):
            response.headers["Cache-Control"] = "no-cache"
        return response

    @app.api_route("/api/{path:path}", methods=PROXY_METHODS)
    async def proxy_api(request: Request):
        target = request.scope["raw_path"].decode("ascii")
        if request.url.query:
            target = f"{target}?{request.url.query}"
        headers = {
            name: value
            for name, value in request.headers.items()
            if name.lower() not in DROPPED_REQUEST_HEADERS
        }
        headers["accept-encoding"] = "identity"
        upstream_request = client.build_request(
            request.method, target, headers=headers, content=await request.body(),
        )
        try:
            upstream_response = await client.send(upstream_request, stream=True)
        except httpx.HTTPError as e:
            return Response(f"Upstream unreachable: {e}", status_code=502)
        response_headers = {
            name: value
            for name, value in upstream_response.headers.items()
            if name.lower() not in HOP_BY_HOP
        }
        return StreamingResponse(
            upstream_response.aiter_raw(),
            status_code=upstream_response.status_code,
            headers=response_headers,
            background=BackgroundTask(upstream_response.aclose),
        )

    @app.websocket("/ws/{path:path}")
    async def proxy_websocket(client_socket: WebSocket, path: str):
        await client_socket.accept()
        try:
            async with websockets.connect(f"{ws_base}/ws/{path}") as upstream_socket:

                async def client_to_upstream():
                    while True:
                        await upstream_socket.send(await client_socket.receive_text())

                async def upstream_to_client():
                    async for message in upstream_socket:
                        await client_socket.send_text(message)

                tasks = [
                    asyncio.create_task(client_to_upstream()),
                    asyncio.create_task(upstream_to_client()),
                ]
                await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in tasks:
                    task.cancel()
        except (OSError, websockets.WebSocketException, WebSocketDisconnect):
            pass
        finally:
            try:
                await client_socket.close()
            except (RuntimeError, WebSocketDisconnect):
                pass

    app.mount("/", StaticFiles(directory=str(frontend), html=True), name="frontend")
    return app


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Serve the frontend from this checkout and proxy /api and /ws to a deployed server.",
    )
    parser.add_argument(
        "--upstream",
        default=os.environ.get("READ_ALOUD_UPSTREAM"),
        help="Base URL of the deployed server, e.g. https://read-aloud.example.ts.net "
        "(or set READ_ALOUD_UPSTREAM)",
    )
    parser.add_argument("--port", type=int, default=8801, help="Local port (default 8801)")
    parser.add_argument("--dir", default="pwa", help="Frontend folder: pwa (the current app, default) or web (the new one)")
    args = parser.parse_args()

    if not args.upstream or not args.upstream.startswith(("http://", "https://")):
        parser.error("--upstream (or READ_ALOUD_UPSTREAM) must be an http(s) URL")
    upstream = args.upstream.rstrip("/")
    frontend = ROOT / args.dir
    if not (frontend / "index.html").exists():
        parser.error(f"--dir {args.dir}: no index.html in {frontend}")

    print(f"Serving {frontend} at http://localhost:{args.port}")
    print(f"Proxying /api and /ws to {upstream}")
    print("API calls act on the live server's data.")
    uvicorn.run(build_app(upstream, frontend), host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    sys.exit(main())
