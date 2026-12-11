"""Real-data smoke test: every read-only route against a temporary copy of dev-data/.

Not a pytest test and not snapshotted (real data changes). Run:

    python -m tests.characterization.smoke_real_data [--out report.md]

Copies dev-data/ (without work/) to a temp dir, optionally with another database (``--db``), points the app at the copy, starts it with
TestClient, calls every GET route for each local novel as three identities, and
reports errors plus data that looks inconsistent. `/internal/work/next` is skipped
because it writes (it leases work), and the voice preview because it needs Kokoro.
"""

from __future__ import annotations

import argparse
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEV = ROOT / "dev-data"
IDENTITIES = {"anonymous": {}, "main_listener": {},
              "other": {"Tailscale-User-Login": "someone@example.com"}}


def _main_listener(db: Path) -> str:
    """The user with the most listened chapters (read from the data, not hardcoded)."""
    con = sqlite3.connect(db)
    try:
        row = con.execute("SELECT user_id FROM listened_chapters GROUP BY user_id "
                          "ORDER BY COUNT(*) DESC LIMIT 1").fetchone()
    finally:
        con.close()
    return row[0] if row else "nobody@example.com"


def _prepare(db: Path | None = None) -> Path:
    tmp = Path(tempfile.mkdtemp(prefix="smoke-dev-"))
    shutil.copytree(DEV, tmp / "data", ignore=shutil.ignore_patterns("work"))
    if db is not None:   # e.g. a copy repaired by scripts/recover_orphan_chapters.py
        shutil.copy(db, tmp / "data" / "audiobooks.db")
    cfg = tmp / "config.yaml"
    cfg.write_text(
        "server:\n"
        f"  data_dir: {(tmp / 'data').as_posix()}\n"
        f"  database_path: {(tmp / 'data' / 'audiobooks.db').as_posix()}\n"
        "  host: 127.0.0.1\n",
        encoding="utf-8",
    )
    os.environ["READ_ALOUD_CONFIG"] = str(cfg)
    return tmp


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path)
    ap.add_argument("--db", type=Path, help="use this database (copied) instead of dev-data/audiobooks.db")
    args = ap.parse_args()
    if "app.config" in sys.modules:
        raise SystemExit("app was imported before the temp config was set")
    tmp = _prepare(args.db)

    from fastapi.testclient import TestClient

    import app.database
    import app.queue_signal
    from app.main import app as fastapi_app

    assert Path(app.database.DATABASE_PATH).is_relative_to(tmp)
    app.queue_signal.notify_queue_changed = lambda: None

    data = tmp / "data"
    IDENTITIES["main_listener"] = {"Tailscale-User-Login": _main_listener(data / "audiobooks.db")}
    novel_ids = sorted(p.name for p in (data / "novels").iterdir() if p.is_dir())
    errors: list[str] = []
    notes: list[str] = []
    timings: list[tuple[float, str]] = []

    def get(client, url, who="anonymous", ok=(200,), **kw):
        t0 = time.perf_counter()
        r = client.get(url, headers=IDENTITIES[who], **kw)
        dt = time.perf_counter() - t0
        timings.append((dt, f"GET {url} as {who}"))
        if r.status_code not in ok:
            errors.append(f"GET {url} as {who}: {r.status_code} {r.text[:200]}")
        return r

    with TestClient(fastapi_app, raise_server_exceptions=False) as client:
        r = get(client, "/api/novels")
        listed = {n["id"]: n for n in r.json()}
        notes.append(f"/api/novels lists {len(listed)} novels (whole DB, not just the 3 copied).")
        for who in IDENTITIES:
            get(client, "/api/me", who)
            get(client, "/api/notes/search", who, params={"q": "a"})
        get(client, "/api/jobs")
        get(client, "/api/queue")
        get(client, "/api/settings/voices")
        for nid in novel_ids:
            _check_novel(client, get, nid, data, listed.get(nid), notes, errors)

    timings.sort(reverse=True)
    lines = ["# Real-data smoke test", "",
             f"Novels checked: {', '.join(novel_ids)}", "",
             f"## Errors ({len(errors)})", *([f"- {e}" for e in errors] or ["- none"]), "",
             "## Looks wrong or worth knowing", *[f"- {n}" for n in notes], "",
             "## Slowest calls", *[f"- {dt * 1000:.0f} ms: {what}" for dt, what in timings[:8]]]
    report = "\n".join(lines) + "\n"
    print(report)
    if args.out:
        args.out.write_text(report, encoding="utf-8")
    shutil.rmtree(tmp, ignore_errors=True)


def _check_novel(client, get, nid, data: Path, novel, notes, errors) -> None:
    short = nid[:8]
    if novel is None:
        errors.append(f"{short}: folder copied but novel missing from /api/novels")
        return
    get(client, f"/api/novels/{nid}")
    get(client, f"/api/novels/{nid}/cover", ok=(200, 404))
    chapters = get(client, f"/api/novels/{nid}/chapters").json()
    by_status: dict[str, int] = {}
    for c in chapters:
        by_status[c["status"]] = by_status.get(c["status"], 0) + 1
    stale_t = sum(c["translation_stale"] for c in chapters)
    stale_a = sum(c["audio_stale"] for c in chapters)
    notes.append(f"{short} ({novel['title']}): {len(chapters)} chapter rows {by_status}; "
                 f"total_chapters={novel['total_chapters']}, processed={novel['processed_chapters']}, "
                 f"status={novel['status']}, queue={novel['queue_status']}; "
                 f"stale flags: translation {stale_t}, audio {stale_a}.")
    if novel["total_chapters"] != len(chapters):
        notes.append(f"{short}: total_chapters ({novel['total_chapters']}) != chapter rows ({len(chapters)}).")
    if novel["processed_chapters"] != by_status.get("audio_ready", 0):
        notes.append(f"{short}: processed_chapters ({novel['processed_chapters']}) != audio_ready rows "
                     f"({by_status.get('audio_ready', 0)}).")
    numbers = [c["chapter_number"] for c in chapters]
    if numbers and numbers != list(range(numbers[0], numbers[0] + len(numbers))):
        gaps = sorted(set(range(numbers[0], numbers[-1] + 1)) - set(numbers))
        notes.append(f"{short}: chapter numbers have {len(gaps)} gaps (first: {gaps[:5]}).")

    folder = data / "novels" / nid
    missing_zh = [c["chapter_number"] for c in chapters
                  if not (folder / f"chapter_{c['chapter_number']:04d}.zh.txt").exists()]
    missing_en = [c["chapter_number"] for c in chapters if c["status"] == "audio_ready"
                  and not (folder / f"chapter_{c['chapter_number']:04d}.en.txt").exists()]
    if missing_zh:
        notes.append(f"{short}: {len(missing_zh)} chapters have no .zh.txt (first: {missing_zh[:5]}).")
    if missing_en:
        notes.append(f"{short}: {len(missing_en)} audio_ready chapters have no .en.txt "
                     f"(first: {missing_en[:5]}).")

    sample = sorted({numbers[0], numbers[len(numbers) // 2], numbers[-1]}) if numbers else []
    for n in sample:
        get(client, f"/api/novels/{nid}/chapters/{n}")
    ready = [c["chapter_number"] for c in chapters if c["status"] == "audio_ready"]
    audio_ok = audio_missing = 0
    for n in ready[:25]:
        r = client.get(f"/api/novels/{nid}/chapters/{n}/audio")
        if r.status_code == 200:
            audio_ok += 1
        else:
            audio_missing += 1
    if ready:
        notes.append(f"{short}: audio for first {min(25, len(ready))} audio_ready chapters: "
                     f"{audio_ok} served, {audio_missing} 404 (only the first 20 MP3s were copied "
                     f"for big novels, so 404s past that are expected).")
    for kind in ("pre", "post"):
        get(client, f"/api/novels/{nid}/replacements/{kind}")
        get(client, f"/internal/novels/{nid}/replacements/{kind}")
    for who in IDENTITIES:
        pb = get(client, f"/api/novels/{nid}/playback", who).json()
        if numbers and pb["chapter_number"] > numbers[-1]:
            notes.append(f"{short}: {who}'s playback points at chapter {pb['chapter_number']}, "
                         f"past the last chapter {numbers[-1]}.")
        get(client, f"/api/novels/{nid}/notes", who)
    con = sqlite3.connect(data / "audiobooks.db")
    try:
        over = con.execute(
            "SELECT COUNT(*) FROM listened_chapters l WHERE novel_id = ? AND NOT EXISTS "
            "(SELECT 1 FROM chapters c WHERE c.novel_id = l.novel_id "
            "AND c.chapter_number = l.chapter_number)", (nid,)).fetchone()[0]
        jobs = [r[0] for r in con.execute("SELECT id FROM jobs WHERE novel_id = ?", (nid,))]
    finally:
        con.close()
    if over:
        notes.append(f"{short}: {over} listened marks point at chapters with no row.")
    for jid in jobs[:5]:
        get(client, f"/api/jobs/{jid}")


if __name__ == "__main__":
    main()
