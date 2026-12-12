"""Phase 2b check: drag-to-reorder in the PWA's queue, against the new server, in headless Chromium.

    python -m bench.rehearsal.pwa_reorder_check

Copies the dress rehearsal's database (``dev-data/work/dress``) into ``dev-data/work/pwa_reorder/``,
queues three works on that copy, and serves the PWA from the new server (in this process,
localhost, dev identity) twice:

1. with ``pwa/sortable.min.js`` as it was before the fix (taken from git, commit ``FIX_PARENT``),
   with and without the page's CDN fallback (``cdn.jsdelivr.net`` blocked);
2. with the fixed file in ``pwa/``, CDN blocked (the local file must work on its own).

Each time: open the queue, record page errors and whether ``Sortable`` exists, drag the last
work's handle above the first, then read the order from ``/api/queue`` and from the page after a
reload. Writes ``bench/results/phase2b/pwa_reorder.json`` and a screenshot per run in the work
folder. Nothing outside ``dev-data/work`` is written.
"""

from __future__ import annotations

import json
import shutil
import sqlite3
import subprocess
import threading
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "dev-data" / "work" / "dress" / "data"
WORK = ROOT / "dev-data" / "work" / "pwa_reorder"
OUT = ROOT / "bench" / "results" / "phase2b" / "pwa_reorder.json"
FIX_PARENT = "7b90ac5"          # a commit before the fix: its pwa/sortable.min.js is the corrupt one
PORT = 8804


def setup() -> tuple[Path, list[str]]:
    if WORK.exists():
        shutil.rmtree(WORK)
    data = WORK / "data"
    data.mkdir(parents=True)
    db = data / "audiobooks.db"
    shutil.copy(SRC / "audiobooks.db", db)
    from readaloud.adapters.persistence.sqlite.migrator import migrate
    migrate(db, now="2026-12-12 00:00:00", options={"skip_orphan_recovery": True, "skip_url_backfill": True})
    con = sqlite3.connect(db)
    with con:
        con.execute("UPDATE jobs SET state = 'cancelled' WHERE state IN ('pending', 'leased')")
        con.execute("DELETE FROM queue_order")
        works = [r[0] for r in con.execute("SELECT id FROM works WHERE removed_at IS NULL ORDER BY id LIMIT 3")]
        for pos, wid in enumerate(works, 1):
            con.execute("INSERT INTO queue_order (work_id, position, paused, updated_at) VALUES (?, ?, 1, ?)",
                        (wid, pos, "2026-12-12 00:00:00"))
    con.close()
    return db, works


def pwa_copy(name: str, sortable: bytes) -> Path:
    d = WORK / name
    shutil.copytree(ROOT / "pwa", d)
    (d / "sortable.min.js").write_bytes(sortable)
    return d


def serve(db: Path, pwa: Path):
    import uvicorn
    from readaloud.adapters.persistence.sqlite import SqliteStore
    from readaloud.adapters.storage.datadir import DataDirStore
    from readaloud.apps.server.compat_app import create_app
    from readaloud.apps.server.deps import ServerDeps
    from readaloud.base.models import VoicePreset
    deps = ServerDeps(store=SqliteStore(db), files=DataDirStore(db.parent),
                      render_preset=lambda: VoicePreset.single("af_bella", "kokoro", legacy=True))
    server = uvicorn.Server(uvicorn.Config(create_app(deps, pwa_dir=pwa, run_acquire_pool=False), host="127.0.0.1",
                                           port=PORT, log_level="warning"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    for _ in range(100):
        try:
            httpx.get(f"http://127.0.0.1:{PORT}/api/queue", timeout=2)
            break
        except httpx.HTTPError:
            time.sleep(0.1)
    return server, t


def api_order() -> list[str]:
    return [q["novel_id"] for q in httpx.get(f"http://127.0.0.1:{PORT}/api/queue", timeout=10).json()]


def drag_check(name: str, block_cdn: bool) -> dict:
    from playwright.sync_api import sync_playwright
    base = f"http://127.0.0.1:{PORT}"
    res: dict = {"before": api_order(), "cdn_blocked": block_cdn}
    with sync_playwright() as p:
        b = p.chromium.launch(headless=True)
        page = b.new_page(viewport={"width": 420, "height": 900})
        if block_cdn:
            page.route("**/cdn.jsdelivr.net/**", lambda route: route.abort())
        errors, console = [], []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.on("console", lambda m: console.append(f"{m.type}: {m.text}") if "ortable" in m.text else None)
        page.goto(base + "/", wait_until="networkidle", timeout=60000)
        page.click("#btn-queue")
        page.wait_for_selector("#queue-list .queue-item", timeout=15000)
        page.wait_for_timeout(1500)
        res["sortable_defined"] = page.evaluate("typeof Sortable !== 'undefined'")
        res["sortable_version"] = page.evaluate("typeof Sortable !== 'undefined' ? Sortable.version : null")
        res["page_errors"] = errors[:3]
        res["console"] = console[:4]
        handles = page.locator("#queue-list .queue-item .queue-drag-handle")
        first, last = handles.nth(0).bounding_box(), handles.nth(handles.count() - 1).bounding_box()
        page.mouse.move(last["x"] + last["width"] / 2, last["y"] + last["height"] / 2)
        page.mouse.down()
        for k in range(1, 16):                     # Sortable's fallback mode follows mouse moves
            y = last["y"] + (first["y"] - 10 - last["y"]) * k / 15
            page.mouse.move(last["x"] + last["width"] / 2, y)
            page.wait_for_timeout(30)
        page.mouse.up()
        page.wait_for_timeout(2000)
        res["dom_after_drag"] = page.evaluate("[...document.querySelectorAll('#queue-list .queue-item')]"
                                              ".map(e => e.dataset.novelId)")
        res["api_after_drag"] = api_order()
        page.reload(wait_until="networkidle")
        page.click("#btn-queue")
        page.wait_for_selector("#queue-list .queue-item", timeout=15000)
        page.wait_for_timeout(1000)
        res["dom_after_reload"] = page.evaluate("[...document.querySelectorAll('#queue-list .queue-item')]"
                                                ".map(e => e.dataset.novelId)")
        page.screenshot(path=str(WORK / f"{name}.png"))
        b.close()
    expected = [res["before"][-1]] + res["before"][:-1]
    res["expected"] = expected
    res["reordered_and_saved"] = res["api_after_drag"] == expected and res["dom_after_reload"] == expected
    return res


def main() -> int:
    db, works = setup()
    broken = subprocess.run(["git", "show", f"{FIX_PARENT}:pwa/sortable.min.js"], cwd=ROOT, capture_output=True,
                            check=True).stdout
    out: dict = {"works_queued": len(works)}
    fixed = (ROOT / "pwa" / "sortable.min.js").read_bytes()
    for name, content, block in (("before_fix_cdn_blocked", broken, True), ("before_fix_with_cdn", broken, False),
                                 ("after_fix_cdn_blocked", fixed, True)):
        # each run starts from the same order
        con = sqlite3.connect(db)
        with con:
            for pos, wid in enumerate(works, 1):
                con.execute("UPDATE queue_order SET position = ? WHERE work_id = ?", (-pos, wid))
            for pos, wid in enumerate(works, 1):
                con.execute("UPDATE queue_order SET position = ? WHERE work_id = ?", (pos, wid))
        con.close()
        server, t = serve(db, pwa_copy(name, content))
        try:
            out[name] = drag_check(name, block)
        finally:
            server.should_exit = True
            t.join(10)
        print(name, json.dumps({k: v for k, v in out[name].items() if k in
                                ("sortable_defined", "page_errors", "reordered_and_saved")}, ensure_ascii=False))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, indent=1, ensure_ascii=False), encoding="utf-8")
    return 0 if (out["after_fix_cdn_blocked"]["reordered_and_saved"]
                 and not out["before_fix_cdn_blocked"]["reordered_and_saved"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
