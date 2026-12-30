"""Final migration dry run on a fresh production backup (phase 2b part 2).

    python -m bench.final.dry_run run --backup dev-data/final/backup-2026-12-12.db \\
        --novels "N:/Read-Aloud/novels" --catalog-owner <login>
    python -m bench.final.dry_run doc          # writes docs/restructure/final_dry_run.md

``run`` works only on copies: the backup copy is copied again for each run into
``dev-data/final/`` (gitignored). The production ``novels`` folder is only *listed* (the
audio-file check and chapter recovery list directories; nothing there is opened or written).

1. Two runs of the real migrate CLI, each on a fresh copy, with a fixed ``--now``, all
   migrations (0000-0008), the URL backfill (chapter lists fetched once, then from the cache so
   both runs see the same lists), and the catalog owner. Each is timed.
2. Both runs' reports and per-table database digests must be identical.
3. Spot checks on run A: the catalog owner line, users and libraries, the recovered chapters of
   e03116b8 (numbers, web addresses), and "check for updates" for that work through the acquire
   pool (one live page fetch).
4. Read requests on a copy of run A, through the new server in-process (no socket): every compat
   read route for every work, as three identities, and the /api/v2 reads. Audio and covers are
   served from ``dev-data`` (never the production folder), so files that exist only on the
   share answer 404; only 5xx answers count as errors.

Results: ``dev-data/final/result.json`` (summary numbers only) and the two migration reports.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import shutil
import sqlite3
import stat
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FINAL = ROOT / "dev-data" / "final"
RESULT = FINAL / "result.json"
RECOVERED = "e03116b8-5752-4131-9b2f-6de430c34967"
NOW = "2026-12-13 12:00:00"


def _copy(src: Path, dst: Path) -> Path:
    if dst.exists():
        dst.chmod(stat.S_IWRITE)
        dst.unlink()
    shutil.copyfile(src, dst)          # copyfile: the read-only flag of the source isn't carried over
    return dst


def _migrate(db: Path, report: Path, args, cache: Path) -> dict:
    cmd = [sys.executable, "-m", "readaloud.apps.cli.migrate", "--db", str(db), "--legacy-novels", args.novels,
           "--config", str(ROOT / "config.yaml.example"), "--catalog-owner", args.catalog_owner,
           "--toc-cache", str(cache), "--now", NOW, "--report", str(report)]
    t0 = time.perf_counter()
    r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
    took = time.perf_counter() - t0
    return {"seconds": round(took, 1), "exit": r.returncode, "stdout": r.stdout.strip().splitlines()[-3:],
            "stderr": r.stderr.strip().splitlines()[-5:]}


def _strip_volatile(rep: dict) -> dict:
    return json.loads(json.dumps(rep, default=str))


def run(args) -> int:
    from readaloud.apps.cli.db_digest import digest
    FINAL.mkdir(parents=True, exist_ok=True)
    backup = Path(args.backup)
    cache = FINAL / "toc_cache"
    out: dict = {"backup": backup.name, "now": NOW, "runs": {}}
    for name in ("a", "b"):
        db = _copy(backup, FINAL / f"run_{name}.db")
        out["runs"][name] = _migrate(db, FINAL / f"run_{name}.json", args, cache)
        print(name, out["runs"][name], flush=True)
        if out["runs"][name]["exit"] != 0:
            RESULT.write_text(json.dumps(out, indent=1), encoding="utf-8")
            print("migration failed: stopping", file=sys.stderr)
            return 1
    ra = json.loads((FINAL / "run_a.json").read_text(encoding="utf-8"))
    rb = json.loads((FINAL / "run_b.json").read_text(encoding="utf-8"))
    da, db_ = digest(str(FINAL / "run_a.db")), digest(str(FINAL / "run_b.db"))
    out["identical"] = {"reports": _strip_volatile(ra) == _strip_volatile(rb), "digests": da == db_,
                        "tables": len(da), "differing_tables": sorted(k for k in set(da) | set(db_) if da.get(k) != db_.get(k))}
    out["checks"] = spot_checks(FINAL / "run_a.db", ra, args)
    out["reads"] = read_requests(FINAL / "run_a.db", args)
    RESULT.write_text(json.dumps(out, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("runs", "identical")}, indent=1))
    print(json.dumps(out["checks"], indent=1, default=str))
    print(json.dumps({k: v for k, v in out["reads"].items() if k != "errors"}, indent=1))
    return 0


def spot_checks(db: Path, rep: dict, args) -> dict:
    con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
    q = lambda sql, *a: con.execute(sql, a).fetchall()
    works = q("SELECT COUNT(*) FROM works WHERE removed_at IS NULL")[0][0]
    vis = rep.get("visibility", {})
    users = [r[0] for r in q("SELECT id FROM users ORDER BY id")]
    entries = dict(q("SELECT user_id, COUNT(*) FROM library_entries WHERE removed_at IS NULL GROUP BY user_id"))
    added_by = dict(q("SELECT COALESCE(added_by, '(none)'), COUNT(*) FROM works GROUP BY 1"))
    rec = q("SELECT COUNT(*), MIN(number), MAX(number), SUM(source_ref IS NULL) FROM sections "
            "WHERE work_id = ? AND removed_at IS NULL AND number BETWEEN 1144 AND 2392", RECOVERED)[0]
    missing_urls = q("SELECT COUNT(*) FROM sections WHERE source_ref IS NULL AND removed_at IS NULL")[0][0]
    con.close()
    out = {
        "catalog_owner": {"is_given_login": vis.get("owner") == args.catalog_owner, "chosen_by": vis.get("chosen_by"),
                          "applied_to": vis.get("applied_to"), "works": vis.get("works"),
                          "all_works_added_by_owner": added_by == {args.catalog_owner: works}},
        "users": {"count": len(users), "only_the_catalog_owner": users == [args.catalog_owner],
                  "entries_per_user": {("catalog owner" if u == args.catalog_owner else "other"): n for u, n in entries.items()},
                  "other_users_with_entries": sum(1 for u in entries if u != args.catalog_owner)},
        "recovered_e03116b8": {"sections_1144_2392": rec[0], "min": rec[1], "max": rec[2], "without_url": rec[3]},
        "recovered_total": rep.get("recovered", {}).get("total_recovered"),
        "sections_without_url": missing_urls,
        "check_for_updates": check_for_updates(db),
    }
    return out


def check_for_updates(db: Path) -> dict:
    """The acquire pool asked for 1 new chapter of e03116b8 (what "check for updates" does), on a copy."""
    from readaloud.adapters.persistence.sqlite import SqliteStore
    from readaloud.adapters.sources.registry import source_for
    from readaloud.adapters.storage.datadir import DataDirStore
    from readaloud.apps.server.acquire_pool import AcquirePool
    from readaloud.apps.server.deps import ServerDeps
    from readaloud.base.config import load_settings
    from readaloud.base.models import VoicePreset
    copy = _copy(db, FINAL / "updates_check.db")
    scraper = load_settings(ROOT / "config.yaml.example").scraper
    fetched: list[str] = []

    def counted(url):
        src = source_for(url, scraper)
        inner = src.fetcher

        class Counting:
            async def get(self, u, **kw):
                fetched.append(u)
                return await inner.get(u, **kw)

            async def close(self):
                await inner.close()
        src.fetcher = Counting()
        return src

    d = ServerDeps(store=SqliteStore(copy), files=DataDirStore(FINAL / "scratch_data"),
                   render_preset=lambda: VoicePreset.single("af_bella", "kokoro", legacy=True), acquire_source=counted)
    with d.store.session() as s:
        before = len(s.works.sections(RECOVERED))
        last = s.works.last_section(RECOVERED)
        s.acquire.request(RECOVERED, remaining=1, start_url=None, requested_by="final-dry-run", now=d.now())
    asyncio.run(AcquirePool(d, counted, delay_s=scraper.request_delay_seconds).run_once())
    with d.store.session() as s:
        req = s.acquire.get(RECOVERED)
        after = len(s.works.sections(RECOVERED))
    return {"last_chapter": last.number, "last_has_url": bool(last.source_ref), "pages_fetched": len(fetched),
            "request_state": req.state, "error": req.last_error, "new_chapters": after - before}


def read_requests(db: Path, args) -> dict:
    """Every compat read route and the /api/v2 reads, on a copy of the migrated database."""
    from fastapi.testclient import TestClient
    from readaloud.adapters.persistence.sqlite import SqliteStore
    from readaloud.adapters.persistence.sqlite.connection import SqliteTuning
    from readaloud.adapters.storage.datadir import DataDirStore
    from readaloud.apps.server.compat_app import create_app
    from readaloud.apps.server.deps import ServerDeps
    from readaloud.base.models import VoicePreset
    copy = _copy(db, FINAL / "reads.db")
    deps = ServerDeps(store=SqliteStore(copy, SqliteTuning(256, 1024)), files=DataDirStore(ROOT / "dev-data"),
                      render_preset=lambda: VoicePreset.single("af_bella", "kokoro", legacy=True))
    who = {"anonymous": {}, "catalog_owner": {"Tailscale-User-Login": args.catalog_owner},
           "other": {"Tailscale-User-Login": "someone@example.com"}}
    con = sqlite3.connect(f"file:{copy.as_posix()}?mode=ro", uri=True)
    work_ids = [r[0] for r in con.execute("SELECT id FROM works WHERE removed_at IS NULL ORDER BY id")]
    first = dict(con.execute("SELECT work_id, MIN(number) FROM sections WHERE removed_at IS NULL GROUP BY work_id"))
    con.close()
    urls = [("/api/novels", w) for w in who] + [("/api/queue", "anonymous"), ("/api/jobs", "anonymous"),
                                               ("/api/settings/voices", "anonymous")]
    urls += [("/api/me", w) for w in who] + [("/api/notes/search?q=a", w) for w in who]
    for nid in work_ids:
        base, n = f"/api/novels/{nid}", first.get(nid) or 1
        urls += [(base, "anonymous"), (base + "/cover", "anonymous"), (base + "/chapters", "anonymous"),
                 (f"{base}/chapters/{n}", "anonymous"), (f"{base}/chapters/{n}/audio", "anonymous"),
                 (base + "/replacements/pre", "anonymous"), (base + "/replacements/post", "anonymous"),
                 (f"/internal/novels/{nid}/replacements/post", "anonymous")]
        urls += [(base + "/playback", w) for w in who] + [(base + "/notes", w) for w in who]
    v2 = [("/api/v2", "catalog_owner"), ("/api/v2/works", "catalog_owner"), ("/api/v2/catalog?limit=500", "catalog_owner"),
          ("/api/v2/catalog?q=a&in_library=true", "catalog_owner"), ("/api/v2/library", "catalog_owner"),
          ("/api/v2/library", "other"), ("/api/v2/queue", "catalog_owner")]
    for nid in work_ids:
        v2 += [(f"/api/v2/works/{nid}", "catalog_owner"), (f"/api/v2/works/{nid}/sections?limit=1000", "catalog_owner"),
               (f"/api/v2/library/{nid}/progress", "catalog_owner")]
    statuses: Counter = Counter()
    errors: list[dict] = []
    slowest: list[tuple[float, str]] = []
    t0 = time.perf_counter()
    with TestClient(create_app(deps, pwa_dir=ROOT / "pwa", run_acquire_pool=False), raise_server_exceptions=False) as c:
        sec_urls = []
        for url, w in urls + v2:
            t1 = time.perf_counter()
            r = c.get(url, headers=who[w])
            ms = (time.perf_counter() - t1) * 1000
            kind = ("v2 " if url.startswith("/api/v2") else "compat ") + url.split("?")[0].replace(
                next((x for x in work_ids if x in url), "@@"), "{id}")
            statuses[(kind, r.status_code)] += 1
            slowest.append((round(ms), kind))
            if r.status_code >= 500:
                errors.append({"route": kind, "status": r.status_code, "detail": r.text[:200]})
            if url.endswith("/sections?limit=1000") and r.status_code == 200:
                secs = r.json()["sections"]
                if secs:
                    sec_urls += [f"/api/v2/sections/{secs[0]['id']}", f"/api/v2/sections/{secs[-1]['id']}/render"]
        for url in sec_urls:
            r = c.get(url, headers=who["catalog_owner"])
            kind = "v2 " + ("/api/v2/sections/{id}/render" if url.endswith("/render") else "/api/v2/sections/{id}")
            statuses[(kind, r.status_code)] += 1
            if r.status_code >= 500:
                errors.append({"route": kind, "status": r.status_code, "detail": r.text[:200]})
    by_route: dict[str, dict[str, int]] = {}
    for (kind, code), n in sorted(statuses.items()):
        by_route.setdefault(kind, {})[str(code)] = n
    return {"requests": sum(statuses.values()), "works": len(work_ids), "seconds": round(time.perf_counter() - t0, 1),
            "server_errors": len(errors), "errors": errors[:20], "by_route": by_route,
            "slowest": sorted(slowest, reverse=True)[:5]}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--backup", required=True)
    r.add_argument("--novels", required=True, help="the production novels folder: listed only")
    r.add_argument("--catalog-owner", required=True)
    sub.add_parser("doc")
    a = ap.parse_args(argv)
    if a.cmd == "run":
        return run(a)
    from bench.final.doc import write_doc
    return write_doc()


if __name__ == "__main__":
    raise SystemExit(main())
