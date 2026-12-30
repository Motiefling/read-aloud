"""End-to-end dress rehearsal of the new pipeline on dev data (phase 2a), localhost only.

    python -m bench.rehearsal.dress

20 untranslated chapters go through acquire -> normalize -> translate -> speech prep -> validate
-> render on the new server and worker:
- 15 chapters of e03116b8 (1144-1158) whose rows the old app lost; migration 0004 re-attached
  them from their source files (their acquire is the recovery);
- 5 new chapters of 766e02c8, fetched live by the acquire pool (funs.me, 6 requests).
Then the old PWA, served by the new server, is opened in headless Chromium: it must list the
novels, and a new chapter's MP3 must load and play. Writes dev-data/work/dress/timeline.json and
bench/results/phase2a/dress_rehearsal.json; stops everything it started.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import httpx

from bench.engines import HF_CACHE_WSL
from bench.rehearsal.setup import CONFIG

ROOT = Path(__file__).resolve().parents[2]
D = ROOT / "dev-data" / "work" / "dress"
PORT = 8802
BASE = f"http://127.0.0.1:{PORT}"
RECOVERED = "e03116b8-5752-4131-9b2f-6de430c34967"
ACQUIRED = "766e02c8-053d-4e07-9724-57353d8c6d42"
TARGET = {RECOVERED: range(1144, 1159), ACQUIRED: range(6, 11)}


def vram() -> float:
    r = subprocess.run(["nvidia-smi", "--query-gpu=memory.used", "--format=csv,noheader,nounits"], capture_output=True, text=True)
    return float(r.stdout.strip())


def setup() -> Path:
    if D.exists():
        shutil.rmtree(D)
    data = D / "data"
    (data / "novels").mkdir(parents=True)
    for nid in TARGET:
        shutil.copytree(ROOT / "dev-data" / "novels" / nid, data / "novels" / nid)
    db = data / "audiobooks.db"
    shutil.copy(ROOT / "dev-data" / "work" / "p2a_recover.db", db)
    from readaloud.adapters.persistence.sqlite.migrator import migrate
    migrate(db, now="2026-12-11 00:00:00", options={"skip_orphan_recovery": True, "skip_url_backfill": True})
    con = sqlite3.connect(db)
    with con:
        lo, hi = TARGET[RECOVERED].start, TARGET[RECOVERED].stop - 1
        con.execute("UPDATE jobs SET state = 'cancelled' WHERE state IN ('pending', 'leased') AND section_id NOT IN "
                    "(SELECT id FROM sections WHERE work_id = ? AND number BETWEEN ? AND ?)", (RECOVERED, lo, hi))
        con.execute("DELETE FROM queue_order")
        con.execute("INSERT INTO queue_order (work_id, position, paused, updated_at) VALUES (?, 1, 0, '2026-12-11 00:00:00')",
                    (RECOVERED,))
        con.execute("INSERT INTO queue_order (work_id, position, paused, updated_at) VALUES (?, 2, 0, '2026-12-11 00:00:00')",
                    (ACQUIRED,))
        con.execute("INSERT INTO acquire_requests (work_id, remaining, state, requested_by, created_at, updated_at) "
                    "VALUES (?, 5, 'pending', 'dress-rehearsal', '2026-12-11 00:00:00', '2026-12-11 00:00:00')", (ACQUIRED,))
    con.close()
    (D / "logs").mkdir()
    cfg = D / "config.yaml"
    cfg.write_text(CONFIG.format(data=data.as_posix(), db=db.as_posix(), port=PORT, hf=HF_CACHE_WSL,
                                 blocked=(ROOT / "bench/results/blocked_tokens.json").as_posix(), logs=(D / "logs").as_posix(),
                                 sleep_s=300, stop_s=1800, resume_s=60)
                   + "scraper:\n" + _scraper_yaml(), encoding="utf-8")
    return cfg


def _scraper_yaml() -> str:
    import yaml
    sc = yaml.safe_load((ROOT / "config.yaml.example").read_text(encoding="utf-8"))["scraper"]
    return "\n".join("  " + line for line in yaml.safe_dump(sc, allow_unicode=True, sort_keys=False).splitlines()) + "\n"


def statuses() -> dict:
    out = {}
    for nid, rng in TARGET.items():
        rows = httpx.get(f"{BASE}/api/novels/{nid}/chapters", timeout=30).json()
        c: dict[str, int] = {}
        for r in rows:
            if r["chapter_number"] in rng:
                c[r["status"]] = c.get(r["status"], 0) + 1
        out[nid[:8]] = c
    return out


def ready(st) -> int:
    return sum(c.get("audio_ready", 0) for c in st.values())


def pwa_check() -> dict:
    """The old PWA, served by the new server: list the novels, then load and play a new chapter."""
    from playwright.sync_api import sync_playwright
    res: dict = {}
    with sync_playwright() as p:
        b = p.chromium.launch(headless=True)
        page = b.new_page()
        errors: list[str] = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.goto(BASE + "/", wait_until="networkidle", timeout=60000)
        page.wait_for_timeout(3000)
        body = page.inner_text("body")
        titles = {nid: httpx.get(f"{BASE}/api/novels/{nid}", timeout=10).json()["title"] for nid in TARGET}
        res["page_title"] = page.title()
        res["novels_listed"] = {nid[:8]: (t in body) for nid, t in titles.items()}
        res["js_errors"] = errors[:5]
        audio_url = f"/api/novels/{ACQUIRED}/chapters/6/audio"
        res["audio_fetch"] = page.evaluate("""async (u) => { const r = await fetch(u);
            const b = await r.arrayBuffer(); return {status: r.status, type: r.headers.get('content-type'), bytes: b.byteLength}; }""",
                                           audio_url)
        res["audio_play"] = page.evaluate("""async (u) => { const a = new Audio(u); a.muted = true;
            try { await a.play(); } catch (e) { return {error: String(e)}; }
            await new Promise(r => setTimeout(r, 2500)); const t = a.currentTime; a.pause();
            return {played_s: t, duration_s: a.duration}; }""", audio_url)
        page.screenshot(path=str(D / "pwa.png"), full_page=False)
        b.close()
    return res


def main() -> int:
    cfg = setup()
    logs = D / "logs"
    env = {**os.environ, "READ_ALOUD_CONFIG": str(cfg), "PYTHONIOENCODING": "utf-8"}
    t0 = time.time()
    timeline: list[dict] = []

    def mark(event, **kw):
        e = {"t": round(time.time() - t0, 1), "event": event, "vram_mb": vram(), **kw}
        timeline.append(e)
        print(json.dumps(e, ensure_ascii=False), flush=True)
        (D / "timeline.json").write_text(json.dumps(timeline, indent=1, ensure_ascii=False), encoding="utf-8")

    srv = subprocess.Popen([sys.executable, "-m", "readaloud.apps.server", "--config", str(cfg), "--port", str(PORT)],
                           cwd=ROOT, env=env, stdout=open(logs / "server.log", "w"), stderr=subprocess.STDOUT)
    wrk = None
    result: dict = {"ok": False}
    try:
        for _ in range(60):
            try:
                if httpx.get(BASE + "/api/queue", timeout=5).status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(1)
        mark("server up", status=statuses())
        wrk = subprocess.Popen([sys.executable, "-m", "readaloud.apps.worker", "--config", str(cfg)], cwd=ROOT, env=env,
                               stdout=open(logs / "worker.log", "w"), stderr=subprocess.STDOUT)
        mark("worker started")
        first_audio = None
        last = None
        deadline = time.time() + 45 * 60
        while time.time() < deadline:
            st = statuses()
            if st != last:
                mark("status", status=st)
                last = st
            n = ready(st)
            if n and first_audio is None:
                first_audio = round(time.time() - t0, 1)
            if n >= 20 or sum(c.get("error", 0) for c in st.values()):
                break
            time.sleep(5)
        result.update(first_audio_s=first_audio, done_s=round(time.time() - t0, 1), final=statuses())
        mark("pipeline finished", **result)
        result["pwa"] = pwa_check()
        mark("pwa checked", pwa=result["pwa"])
        pw = result["pwa"]
        result["ok"] = (ready(result["final"]) == 20 and all(pw["novels_listed"].values())
                        and pw["audio_fetch"]["status"] == 200 and (pw["audio_play"].get("played_s") or 0) > 0.5)
    finally:
        if wrk:
            wrk.terminate()
            try:
                wrk.wait(120)
            except subprocess.TimeoutExpired:
                wrk.kill()
        subprocess.run(["wsl.exe", "-d", "Ubuntu", "--", "bash", "-lc",
                        "pkill -INT -f '[v]llm serve'; sleep 10; pkill -9 -f '[v]llm serve'; true"], capture_output=True)
        srv.terminate()
        srv.wait(60)
        time.sleep(5)
        mark("all stopped", ok=result.get("ok"))
        result["timeline"] = timeline
        out = ROOT / "bench" / "results" / "phase2a" / "dress_rehearsal.json"
        out.write_text(json.dumps(result, indent=1, ensure_ascii=False), encoding="utf-8")
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
