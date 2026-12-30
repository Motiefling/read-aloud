"""Real-data parity check: the old app and the compatibility layer side by side.

Not a pytest test (real data changes). Run:

    python -m tests.compat.smoke_real_data [--out report.md]

Copies dev-data/ to a temp dir. The old app runs on a copy of the backup DB; the new app runs
on a migrated copy of the same DB (real import). Both start (startup hooks included), then
every read route is called on both for each local novel as three identities, and responses
are compared field by field. Expected differences: derived novel status, works merged away
by the import. Also reports timings.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEV = ROOT / "dev-data"


def _main_listener(db: Path) -> str:
    con = sqlite3.connect(db)
    try:
        row = con.execute("SELECT user_id FROM listened_chapters GROUP BY user_id ORDER BY COUNT(*) DESC LIMIT 1").fetchone()
    finally:
        con.close()
    return row[0]


def _keyed(v):
    """Lists of objects become dicts keyed by their id, so one missing item doesn't shift the
    rest; listened chapter lists become sorted sets."""
    if isinstance(v, list) and v and all(isinstance(x, dict) for x in v):
        key = next((k for k in ("id", "novel_id") if all(k in x for x in v)), None)
        if key:
            return {str(x[key]): _keyed(x) for x in v}
    if isinstance(v, dict):
        return {k: _keyed(x) for k, x in v.items()}
    return v


def _flatten(v, p=""):
    if isinstance(v, dict):
        for k, x in v.items():
            yield from _flatten(x, f"{p}.{k}" if p else str(k))
    elif isinstance(v, list):
        for i, x in enumerate(v):
            yield from _flatten(x, f"{p}[{i}]")
    else:
        yield p, v


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path)
    ap.add_argument("--latency-json", type=Path, default=ROOT / "bench" / "results" / "phase1" / "compat_latency.json")
    args = ap.parse_args()
    if "app.config" in sys.modules:
        raise SystemExit("app was imported before the temp config was set")
    tmp = Path(tempfile.mkdtemp(prefix="compat-smoke-"))
    data = tmp / "data"
    shutil.copytree(DEV, data, ignore=shutil.ignore_patterns("work"))
    old_db, new_db = data / "audiobooks.db", tmp / "migrated.db"
    shutil.copy(old_db, new_db)
    (tmp / "config.yaml").write_text(
        f"server:\n  data_dir: {data.as_posix()}\n  database_path: {old_db.as_posix()}\n  host: 127.0.0.1\n"
        "tts:\n  voice: af_bella\n", encoding="utf-8")
    os.environ["READ_ALOUD_CONFIG"] = str(tmp / "config.yaml")

    from fastapi.testclient import TestClient

    import app.database
    import app.queue_signal
    from app.config import settings as old_settings
    from app.main import app as old_app
    from readaloud.adapters.persistence.sqlite import SqliteStore
    from readaloud.adapters.persistence.sqlite.migrator import migrate
    from readaloud.adapters.storage.datadir import DataDirStore
    from readaloud.apps.server.compat_app import create_app
    from readaloud.apps.server.deps import ServerDeps
    from readaloud.adapters.persistence.sqlite.connection import SqliteTuning
    from readaloud.base.config import DatabaseSettings
    from readaloud.base.models import VoicePreset

    assert Path(app.database.DATABASE_PATH).is_relative_to(tmp)
    app.queue_signal.notify_queue_changed = lambda: None
    t0 = time.perf_counter()
    migrate(new_db, now=time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
            options={"legacy_novels": str(data / "novels"), "voice": old_settings.tts.voice, "speed": old_settings.tts.speed, "tts_engine": "kokoro"})
    migrate_s = time.perf_counter() - t0

    db_conf = DatabaseSettings()
    deps = ServerDeps(store=SqliteStore(new_db, SqliteTuning(db_conf.cache_mb, db_conf.mmap_mb)), files=DataDirStore(data),
                      render_preset=lambda: VoicePreset.single(old_settings.tts.voice, "kokoro", 1.0, legacy=True))
    listener = _main_listener(old_db)
    who = {"anonymous": {}, "main_listener": {"Tailscale-User-Login": listener},
           "other": {"Tailscale-User-Login": "someone@example.com"}}
    novel_ids = sorted(p.name for p in (data / "novels").iterdir() if p.is_dir())

    urls: list[tuple[str, str]] = [("/api/novels", w) for w in who] + [("/api/queue", "anonymous"), ("/api/jobs", "anonymous"),
                                                                       ("/api/settings/voices", "anonymous")]
    urls += [("/api/me", w) for w in who]
    for nid in novel_ids:
        base = f"/api/novels/{nid}"
        urls += [(base, "anonymous"), (base + "/cover", "anonymous"), (base + "/chapters", "anonymous"),
                 (base + "/chapters/1", "anonymous"), (base + "/chapters/1/audio", "anonymous"),
                 (base + "/replacements/pre", "anonymous"), (base + "/replacements/post", "anonymous"),
                 (f"/internal/novels/{nid}/replacements/post", "anonymous")]
        urls += [(base + "/playback", w) for w in who] + [(base + "/notes", w) for w in who]
    urls += [("/api/notes/search?q=a", w) for w in who]

    def body(r):
        if r.headers.get("content-type", "").startswith("application/json"):
            return r.json()
        return {"bytes": len(r.content), "sha1": hashlib.sha1(r.content).hexdigest()[:12]}

    results = []
    with TestClient(old_app) as oc, TestClient(create_app(deps, pwa_dir=tmp / "none")) as nc:
        for url, w in urls:
            t1 = time.perf_counter(); ro = oc.get(url, headers=who[w]); to = time.perf_counter() - t1
            t1 = time.perf_counter(); rn = nc.get(url, headers=who[w]); tn = time.perf_counter() - t1
            a, b = dict(_flatten(_keyed(body(ro)))), dict(_flatten(_keyed(body(rn))))
            diff = sorted(k for k in set(a) | set(b) if a.get(k, "<absent>") != b.get(k, "<absent>"))
            results.append({"url": url, "as": w, "status": (ro.status_code, rn.status_code), "diff": diff,
                            "a": a, "b": b, "old_ms": round(to * 1000), "new_ms": round(tn * 1000)})

        # latency: a few representative routes, 7 timed calls each on both apps (after warm-up)
        biggest = max(novel_ids, key=lambda n: len(oc.get(f"/api/novels/{n}/chapters").json()))
        timed = [("/api/novels", "main_listener"), ("/api/queue", "anonymous"), ("/api/me", "main_listener"),
                 ("/api/jobs", "anonymous"), (f"/api/novels/{biggest}/chapters", "anonymous"),
                 (f"/api/novels/{biggest}/chapters/1", "anonymous")]
        latency = []
        for url, w in timed:
            runs = {"old": [], "new": []}
            for _ in range(7):
                for name, c in (("old", oc), ("new", nc)):
                    t1 = time.perf_counter(); c.get(url, headers=who[w]); runs[name].append(round((time.perf_counter() - t1) * 1000, 1))
            label = url.replace(biggest, "<6,500-chapter novel>")
            latency.append({"route": label, **runs})
        out_json = args.latency_json
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps({"novel_sections": len(nc.get(f"/api/novels/{biggest}/chapters").json()),
                                        "routes": latency}, indent=1), encoding="utf-8")

    lines = ["# Compatibility layer on real data: old app vs new app", "",
             f"Novels compared: {', '.join(n[:8] for n in novel_ids)}. Import took {migrate_s:.0f} s.", ""]
    same = sum(1 for r in results if not r["diff"] and r["status"][0] == r["status"][1])
    lines += [f"**{same} of {len(results)} responses identical** (status and every JSON field).", ""]
    lines += ["| Route | As | Status old/new | Fields that differ | ms old/new |", "|---|---|---|---|---|"]
    kinds = Counter()
    for r in results:
        if not r["diff"] and r["status"][0] == r["status"][1]:
            continue
        import re
        norm = lambda k: re.sub(r"[0-9a-f]{8}-[0-9a-f-]{27}", "<id>", re.sub(r"\[\d+\]", "[]", k))
        groups = Counter(norm(k) for k in r["diff"])
        detail = []
        for g, n in groups.items():
            vals = Counter((str(r["a"].get(k, "<absent>")), str(r["b"].get(k, "<absent>"))) for k in r["diff"]
                           if norm(k) == g)
            top = ", ".join(f"{x}→{y} ×{c}" for (x, y), c in vals.most_common(3))
            detail.append(f"`{g}` ({n}: {top})")
            kinds[g] += n
        lines.append(f"| `{r['url']}` | {r['as']} | {r['status'][0]}/{r['status'][1]} | {'; '.join(detail)[:600]} | "
                     f"{r['old_ms']}/{r['new_ms']} |")
    slow = sorted(results, key=lambda r: -r["new_ms"])[:5]
    lines += ["", "Slowest on the new app: " + ", ".join(f"`{r['url']}` {r['new_ms']} ms (old {r['old_ms']} ms)" for r in slow), ""]
    text = "\n".join(lines) + "\n"
    sys.stdout.buffer.write(text.encode("utf-8"))
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text, encoding="utf-8")
    shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
