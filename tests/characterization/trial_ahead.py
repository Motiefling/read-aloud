"""Trial of migration 0009 on a COPY of the library. Prints no titles, logins or addresses.

  python -m tests.characterization.trial_ahead lease OUT DB          the jobs a worker would get, in order (run with the old code before
                                              the migration and with the new code after it; compare the two files).
                                              Continues every book in that copy, so use a copy of its own
  python -m tests.characterization.trial_ahead run DB CONFIG WORKDIR       migrated copy: starts the server on 127.0.0.1:8899 with an empty data
                                              folder and no way out to the internet, and plays through the feature
Run from the checkout to test, with PYTHONPATH set to it."""
import json, os, sqlite3, subprocess, sys, time, urllib.error, urllib.request
from pathlib import Path


def leases(db):
    from readaloud.adapters.persistence.sqlite.store import SqliteStore
    from readaloud.base.vocab import Pool
    from readaloud.core.queue import rules
    out, ms = {}, {}
    with SqliteStore(db).reading() as s:
        for pool in (Pool.TRANSLATE, Pool.RENDER):
            t = time.perf_counter()
            s.queue.lease_candidates(pool, 1)
            ms[pool.value] = round((time.perf_counter() - t) * 1000, 1)
            out[pool.value] = [c.job_id for c in rules.pick(s.queue.lease_candidates(pool, 300), 300)]
    return out, ms


def main_lease(out, db):
    con = sqlite3.connect(db)
    with con:
        con.execute("UPDATE queue_order SET paused = 0")      # or there is hardly anything to compare
    con.close()
    ids, ms = leases(db)
    Path(out).write_text(json.dumps(ids))
    print("ms for one question:", ms, "| jobs listed:", {k: len(v) for k, v in ids.items()})


def main_run(db, config, workdir):
    import yaml
    work = Path(workdir); data = work / "data"; data.mkdir(parents=True, exist_ok=True)
    cfg = yaml.safe_load(Path(config).read_text(encoding="utf-8"))
    cfg["server"].update(data_dir=str(data), database_path=str(Path(db).resolve()), host="127.0.0.1", port=8899)
    cfg_path = work / "config.yaml"
    cfg_path.touch(mode=0o600); cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    con = sqlite3.connect(db, isolation_level=None); con.row_factory = sqlite3.Row
    con.execute("UPDATE acquire_requests SET state = 'done' WHERE state = 'pending'")
    users = [r[0] for r in con.execute("SELECT user_id FROM library_entries WHERE removed_at IS NULL GROUP BY user_id ORDER BY COUNT(*) DESC LIMIT 2")]
    print("users with a shelf:", len(users))
    nowhere = "http://127.0.0.1:9"
    env = {**os.environ, "READ_ALOUD_CONFIG": str(cfg_path), "http_proxy": nowhere, "https_proxy": nowhere,
           "HTTP_PROXY": nowhere, "HTTPS_PROXY": nowhere, "no_proxy": "127.0.0.1", "NO_PROXY": "127.0.0.1"}
    log = open(work / "server.log", "w")
    proc = subprocess.Popen([sys.executable, "-m", "readaloud.apps.server", "--config", str(cfg_path), "--host", "127.0.0.1", "--port", "8899"],
                            env=env, stdout=log, stderr=subprocess.STDOUT)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    bad = []

    def call(method, path, user=0, body=None):
        req = urllib.request.Request("http://127.0.0.1:8899" + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json", "Tailscale-User-Login": users[user]})
        t = time.perf_counter()
        try:
            with opener.open(req, timeout=60) as r:
                raw, code = r.read(), r.status
        except urllib.error.HTTPError as e:
            raw, code = e.read(), e.code
        call.ms = round((time.perf_counter() - t) * 1000)
        try:
            return code, json.loads(raw)
        except ValueError:
            return code, raw

    def check(name, ok, more=""):
        print("ok  " if ok else "FAIL", name, more)
        if not ok:
            bad.append(name)

    try:
        for _ in range(120):
            try:
                if call("GET", "/")[0] == 200:
                    break
            except OSError:
                time.sleep(0.5)
        for u in range(len(users)):
            for path in ("/", "/api/v2/queue", "/api/v2/library", "/api/v2/catalog?limit=5", "/api/v2/worker", "/api/novels"):
                code, _ = call("GET", path, u)
                check(f"user {u + 1} GET {path}", code == 200, f"{code}, {call.ms} ms")
        broken = 0
        works = [w["id"] for w in call("GET", "/api/v2/catalog?limit=500")[1]["works"]]
        for w in works:
            broken += call("GET", f"/api/v2/works/{w}")[0] != 200 or call("GET", f"/api/v2/works/{w}/ahead")[0] != 200
        check("every catalog book and its choice open", broken == 0, f"{len(works)} books")
        q = call("GET", "/api/v2/queue")[1]
        paused = [i for i in q if i["paused"]]
        check("paused books are still paused, with nothing to make", all(i["to_do"] == 0 and i["ahead"] is None for i in paused), f"{len(paused)} paused")
        busy = [i for i in q if not i["paused"]]
        for i in busy:
            n = con.execute("SELECT COUNT(DISTINCT j.section_id) FROM jobs j JOIN sections s ON s.id = j.section_id WHERE s.work_id = ? AND j.state IN ('pending', 'leased')", (i["work_id"],)).fetchone()[0]
            print("     unpaused book: to_do", i["to_do"], "| waiting chapters by jobs", n)
        big = [i["work_id"] for i in paused if i["status_counts"].get("scraped", 0) > 200]
        check("paused books with over 200 to translate", len(big) >= 2, str(len(big)))
        a, b = big[:2]

        # a chapter retried far away from everything, in a book nobody chose anything for
        def first_jobs():
            return leases(db)[0]["translate"]

        def section(work_id, where, args=()):
            return con.execute("SELECT s.*, r.output_key FROM sections s JOIN stage_records r ON r.section_id = s.id AND r.stage = 'normalize' "
                               f"WHERE s.work_id = ? AND r.output_key IS NOT NULL AND {where} ORDER BY s.ordinal DESC LIMIT 1", (work_id, *args)).fetchone()

        def retry(sec):
            f = data / sec["output_key"]
            f.parent.mkdir(parents=True, exist_ok=True); f.write_text("{}")
            return call("POST", f"/api/novels/{sec['work_id']}/chapters/{sec['number']}/retry")

        def work_of(job):
            r = con.execute("SELECT s.work_id, s.ordinal, s.id FROM jobs j JOIN sections s ON s.id = j.section_id WHERE j.id = ?", (job,)).fetchone()
            return tuple(r)

        done = con.execute("SELECT s.work_id FROM renders r JOIN sections s ON s.id = r.section_id JOIN works w ON w.id = s.work_id WHERE w.removed_at IS NULL "
                           "AND s.work_id NOT IN (SELECT work_id FROM queue_order WHERE paused) GROUP BY s.work_id ORDER BY COUNT(*) DESC LIMIT 1").fetchone()[0]
        sec = section(done, "s.number IS NOT NULL AND EXISTS (SELECT 1 FROM renders r2 WHERE r2.section_id = s.id)")
        code, answer = retry(sec)
        check("retry in a book without a choice", code == 200, str(code))
        check("  is leased first", work_of(first_jobs()[0])[2] == sec["id"])

        # Continue on a paused novel
        t = time.perf_counter()
        code, now = call("PUT", f"/api/v2/works/{a}/ahead", 0, {"chapters": None})
        check("Continue on a paused novel", code == 200 and now["to_do"] <= 26 and now["ahead"]["keep"] == 25, f"{code}, to_do {now.get('to_do')}, {call.ms} ms")
        mine = [work_of(j) for j in first_jobs()]
        ours = [o for w, o, _ in mine if w == a]
        place = now["ahead"]["place"]
        check("  only its next chapters are leased", bool(ours) and all(max(place, 1) <= o <= place + 25 for o in ours) and ours == sorted(ours), f"{len(ours)} jobs")
        far = section(a, "s.number IS NOT NULL AND s.ordinal > ?", (place + 100,))
        check("retry far beyond the 25", retry(far)[0] == 200)
        check("  is among the first leased", far["id"] in [w[2] for w in [work_of(j) for j in first_jobs()[:2]]])
        behind = section(a, "s.number IS NOT NULL AND s.ordinal < ?", (max(place, 1),))
        if behind is not None:
            check("retry behind the listener", retry(behind)[0] == 200)
            check("  is among the first leased", behind["id"] in [w[2] for w in [work_of(j) for j in first_jobs()[:3]]])
        else:
            print("     (nothing lies behind the listener in that book)")
        n = now["to_do"]
        code, now = call("POST", f"/api/v2/works/{a}/ahead/more")
        check("25 more", code == 200 and now["to_do"] > n, f"to_do {now['to_do']}")
        ahead_id = con.execute("SELECT id FROM sections WHERE work_id = ? AND ordinal = ?", (a, place + 45)).fetchone()[0]
        code, _ = call("PUT", f"/api/v2/library/{a}/progress", 0, {"section_id": ahead_id, "position_s": 1})
        now = call("GET", f"/api/v2/works/{a}/ahead")[1]
        check("listening on tops it up", code == 200 and now["ahead"]["place"] == place + 45 and now["to_do"] > 0, f"to_do {now['to_do']}")
        code, now = call("PUT", f"/api/v2/works/{b}/ahead", 0, {"chapters": "whole"})
        check("the whole book", code == 200 and now["to_do"] > 200, f"to_do {now['to_do']}")
        order = [work_of(j)[0] for j in first_jobs()]
        last_a = max(i for i, w in enumerate(order) if w == a)
        print("     whole book starts after the other's next chapters: position", last_a, "of", len(order))
        for w in (a, b):
            code, now = call("PUT", f"/api/v2/works/{w}/ahead", 0, {"chapters": "none"})
            check("pause", code == 200 and now["paused"] and now["to_do"] == 0)
        check("nothing of them is leased", not {a, b} & {work_of(j)[0] for j in first_jobs()})
        call("GET", "/api/v2/queue")
        print("     queue page:", call.ms, "ms")
        for w in [i["work_id"] for i in paused]:
            call("PUT", f"/api/v2/works/{w}/ahead", 0, {"chapters": None})
        call("GET", "/api/v2/queue")
        page, ms = call.ms, leases(db)[1]
        check(f"with all {len(paused)} continued: queue page under 2 s, lease question under 0.2 s", page < 2000 and max(ms.values()) < 200, f"{page} ms, {ms}")
    finally:
        proc.terminate()
        try:
            proc.wait(15)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
        cfg_path.unlink(missing_ok=True)      # it holds the worker's token
    text = (work / "server.log").read_text(errors="replace")
    check("no errors in the server's log", "Traceback" not in text and "ERROR" not in text)
    check("integrity", con.execute("PRAGMA quick_check").fetchone()[0] == "ok" and not con.execute("PRAGMA foreign_key_check").fetchall())
    print("RESULT:", "all passed" if not bad else f"{len(bad)} failed: {bad}")
    return bool(bad)


if __name__ == "__main__":
    if "trial" not in Path(sys.argv[3 if sys.argv[1] == "lease" else 2]).name:
        sys.exit("only for a copy: its file name has to contain 'trial'")
    sys.exit({"lease": main_lease, "run": main_run}[sys.argv[1]](*sys.argv[2:]))
