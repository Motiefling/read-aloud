# Cutover: switching production to the new server and worker

A checklist for Port and Alan on cutover evening. Do the steps in order; each step has a check
that must pass before the next one. If a check fails and the fix isn't obvious, **roll back**
(section 8). Rolling back takes about 10 minutes.

**Placeholders** (fill them in locally, e.g. in the gitignored `CUTOVER.local.md`, never here):

| Placeholder | Meaning |
|---|---|
| `<server>` | the home server's Tailscale address or name (the SSH target) |
| `<site>` | the app's Tailscale address, e.g. `https://<machine>.<tailnet>.ts.net` |
| `<date>` | the cutover date, `YYYY-MM-DD` |
| `<you>` | your Tailscale login, for curl tests |
| `<alan-login>` | Alan's Tailscale login (the catalog owner recorded by migration 0008) |
| `<new-tag>` | the git tag of the code being deployed (suggested: `2.0.0`) |

**Who does what:** Alan runs everything on the server (`ssh root@<server>`), Port runs the worker
PC. Times are rough estimates.

**Fixed facts:**

| | Old (today) | New |
|---|---|---|
| Code | tag `1.0.0` (= `main` today) | `<new-tag>` (the restructure branch, merged and tagged) |
| Database | `/opt/read-aloud/data/audiobooks.db`, local disk | same file, migrated in place |
| Data folder | `/data` (shared drive): chapter text and MP3s | same; new audio and section files are added beside the old ones, none changed |
| Server | `uvicorn app.main:app`, port 8800 on all interfaces | `python -m readaloud.apps.server`, port 8800 on **localhost only** |
| Worker (PC) | Celery (`start_worker.bat`), needs the server's Redis | `python -m readaloud.apps.worker`, long-polls `/internal/v1`, manages vLLM |
| Redis | required | not used; stays installed and running for rollback until the window closes |

---

## 1. Before (the day of, before stopping anything)

1. **A fresh, dated backup** (the service keeps running; `.backup` is safe while it does):

       sqlite3 /opt/read-aloud/data/audiobooks.db ".backup /data/audiobooks-<date>.db.bak"

   Check: `sqlite3 /data/audiobooks-<date>.db.bak "PRAGMA integrity_check"` prints `ok`, and
   `ls -l /data/audiobooks-<date>.db.bak` shows a size close to the live file's.
2. **The part 2 dry run passed on this backup:** the migration report (counts, 11/11 invariants,
   1,251 recovered chapters, 1,251 chapter URLs filled) is saved and Port has read it. Keep its
   chapter-list cache folder (`--toc-cache`), so the real run sees the same lists.
   Check: every entry under `invariants` in the report has `"ok": true`, and the counts are written down for step 5.
3. **Tag what is running now**, so rollback has an exact target:

       cd /opt/read-aloud && git describe --tags --always && git status --short

   Check: it prints `1.0.0` and no tracked file is modified (`config.server.yaml` and
   `data/audiobooks.db` are gitignored and don't show). If it isn't `1.0.0`, tag the running
   commit: `git tag pre-cutover-<date>` and use that tag in section 8.
4. **Save the files rollback restores:**

       cp /etc/systemd/system/read-aloud.service /root/read-aloud.service.orig-<date>
       cp /opt/read-aloud/config.server.yaml /root/config.server.yaml.orig-<date>

   Check: `diff` of each copy against its original prints nothing.

## 2. Stop (5 min)

1. **Port: stop the old worker on the PC.** Close the "Read Aloud Worker" window (or Ctrl+C in it).
   Check: no Celery process is left: `Get-CimInstance Win32_Process -Filter "Name='python.exe'" |
   Where-Object CommandLine -match 'celery|start_worker'` prints nothing, and `nvidia-smi` shows no
   read-aloud process.
2. **Alan: stop the service:** `systemctl stop read-aloud`
   Check: `systemctl is-active read-aloud` prints `inactive`; `ss -ltnp | grep 8800` prints nothing.
3. **The rollback backup**, now that nothing writes:

       sqlite3 /opt/read-aloud/data/audiobooks.db ".backup /data/audiobooks-<date>-cutover.db.bak"

   Check: `PRAGMA integrity_check` is `ok`. **This file is the rollback point.**

## 3. Deploy (10 min)

1. **Code:**

       cd /opt/read-aloud
       git fetch origin --tags
       git reset --hard <new-tag>
       venv/bin/pip install -r requirements.txt

   (Same method as `deploy.bat`, but to a tag instead of `main`, and with the `pip install` that
   script skips: the new code adds `nvidia-ml-py`.)
   Check: `git describe --tags` prints `<new-tag>`; `venv/bin/python -c "import readaloud, fastapi"`
   prints nothing; `ls data/audiobooks.db config.server.yaml` shows both still there.
2. **The worker token** (D13): every `/internal` request must carry it, or the server answers 401.
   Generate one, once, on either machine:

       python -c "import secrets; print(secrets.token_urlsafe(32))"

   It goes into **both** configs (step 3.3 here, step 3.5 on the PC) **before either side is
   started**. Keep it out of chat logs and git: the real config files are gitignored.
   Check: it is 43 characters long. The server refuses to start without a token, with the
   example's placeholder, or with fewer than 16 characters.
3. **Production config** `/opt/read-aloud/config.server.yaml`: start from `config.yaml.example`
   and keep the server's real scraper and TTS settings. It must have:

   ```yaml
   server:
     require_login: true                                 # /api refuses requests with no Tailscale login
     data_dir: /data
     database_path: /opt/read-aloud/data/audiobooks.db   # absolute; local disk
     host: 127.0.0.1
     port: 8800
   database: {cache_mb: 256, mmap_mb: 1024}              # mmap is fine: the database is on local disk
   internal_api:
     token: <the token from step 3.2>
   ```

   plus the `translation_models`, `translate_stage`, `validation`, `queue`, `tts` and `scraper`
   sections from the example (the server sends the translation settings to the worker with each job).
   Check:

       venv/bin/python -c "from readaloud.base.config import load_settings as L; s = L('/opt/read-aloud/config.server.yaml'); print(s.server.require_login, s.database_path(), s.data_dir(), s.active_model().model_id, len(s.internal_api.token or ''))"

   prints `True /opt/read-aloud/data/audiobooks.db /data Qwen/Qwen2.5-7B-Instruct-AWQ 43`.
4. **The new unit file**, `/etc/systemd/system/read-aloud.service`, in full:

   ```ini
   [Unit]
   Description=Read-Aloud server (readaloud)
   After=network.target
   RequiresMountsFor=/data

   [Service]
   Type=simple
   User=root
   WorkingDirectory=/opt/read-aloud
   ExecStart=/opt/read-aloud/venv/bin/python -m readaloud.apps.server --config /opt/read-aloud/config.server.yaml --host 127.0.0.1 --port 8800
   Restart=always
   RestartSec=5
   RestartPreventExitStatus=78
   Environment=PYTHONUNBUFFERED=1
   Environment=READ_ALOUD_CONFIG=/opt/read-aloud/config.server.yaml

   [Install]
   WantedBy=multi-user.target
   ```

   Against today's file:

   ```diff
    [Unit]
   -Description=Read-Aloud FastAPI Server
   -After=network.target redis-server.service
   -Requires=redis-server.service
   +Description=Read-Aloud server (readaloud)
   +After=network.target
   +RequiresMountsFor=/data

    [Service]
    Type=simple
    User=root
    WorkingDirectory=/opt/read-aloud
   -ExecStart=/opt/read-aloud/venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8800
   +ExecStart=/opt/read-aloud/venv/bin/python -m readaloud.apps.server --config /opt/read-aloud/config.server.yaml --host 127.0.0.1 --port 8800
    Restart=always
    RestartSec=5
   +RestartPreventExitStatus=78
    Environment=PYTHONUNBUFFERED=1
   -Environment=READ_ALOUD_CONFIG=config.server.yaml
   +Environment=READ_ALOUD_CONFIG=/opt/read-aloud/config.server.yaml

    [Install]
    WantedBy=multi-user.target
   ```

   Why each change:
   - **`RequiresMountsFor=/data`** (pending Alan's answer to open question 3): the service waits
     for the shared drive to be mounted, and won't start without it, instead of serving a library
     whose audio files are missing. Drop the line if `/data` turns out not to be a mount.
   - **No Redis dependency:** the new worker long-polls the server; nothing uses Redis. Redis
     itself stays installed and running until the rollback window closes, because `1.0.0` needs it.
   - **New entry point**, with the config path **absolute** (a relative path depends on the
     folder the service starts in).
   - **`--host 127.0.0.1`:** `tailscale serve` proxies to localhost, so the app only needs to
     listen there. Nobody can then reach port 8800 directly and fake a `Tailscale-User-Login`
     header. (Open question 1: confirm the serve target.)
   - **`RestartPreventExitStatus=78`:** the new server refuses to start, with exit code 78, if
     the database is missing, unmigrated, or given as a relative path. Without this line,
     `Restart=always` would retry every 5 seconds forever; with it the service stays down and
     `journalctl` shows why.

   Then: `systemctl daemon-reload` (don't start it yet).
   Check: `systemctl cat read-aloud` shows the new `ExecStart`; `systemctl is-active read-aloud`
   still prints `inactive`.
5. **Worker config on the PC** (`config.worker.yaml`, gitignored). Port:
   - `internal_api.base_url`: the server is localhost-only now, so the worker can't use
     `http://<server>:8800` any more. It goes through `tailscale serve`, at `<site>` (open
     question 2: serve must forward `/internal/*`).
   - `internal_api.token`: the same token as the server's (step 3.2). `scripts\gaming.bat` reads
     it from this file too.
   - `worker.vllm`: vLLM listens on `127.0.0.1` only. This is fixed in the adapter, not a setting.
   - `worker.render_loops: 2` (PERF_LOG, phase 2b).

   Check: `python -c "from readaloud.base.config import load_settings as L; s = L('config.worker.yaml'); print(s.internal_api.base_url, s.worker.render_loops, len(s.internal_api.token or ''))"` (token length 43), and the
   token matches the server's: `scripts\gaming.bat status` answers instead of 401 once the server runs (step 6).

## 4. Migrate (5-15 min)

1. **Dry run on the real file** (rolls back; nothing changes):

       cd /opt/read-aloud
       venv/bin/python -m readaloud.apps.cli.migrate --db /opt/read-aloud/data/audiobooks.db \
           --legacy-novels /data/novels --config /opt/read-aloud/config.server.yaml \
           --toc-cache /root/toc-cache-<date> --catalog-owner <alan-login> \
           --report /root/migration-<date>-dry.json --dry-run

   Check: exit code 0; `applied` lists `0000` through `0008`; the counts and the invariants in the
   report match the part 2 dry run (same works, sections, listened marks, progress rows, renders;
   `recovered.total_recovered` 1,251; `url_backfill.total_filled` 1,251, `total_unmatched` 0;
   the line `catalog owner: <alan-login> (given (catalog_owner)), applied to N of N works`).
   **Confirm the catalog owner is Alan's Tailscale login before continuing.** Migration 0008 records
   it as the user who added every existing work. Without `--catalog-owner` it guesses the most
   active user and says `guessed`; on the dev copy the guess was Alan's login, but pass it
   explicitly here.
   Any invariant failing, or a count that differs and can't be explained by listening done since
   the part 2 backup: **stop and roll back** (nothing has changed yet, so just start the old
   service again: section 8, steps 4-6).
2. **The real run:** the same command without `--dry-run`, with `--report /root/migration-<date>.json`.
   Check: exit code 0; the report matches the dry run's;
   `sqlite3 /opt/read-aloud/data/audiobooks.db "SELECT MAX(version) FROM schema_version"` prints `8`, and
   `sqlite3 /opt/read-aloud/data/audiobooks.db "SELECT visibility, COUNT(*) FROM works GROUP BY 1"` shows only
   `catalog`.

## 5. Start and smoke-test (15 min)

1. `systemctl start read-aloud`
   Check: `systemctl is-active read-aloud` prints `active`; `journalctl -u read-aloud -n 30`
   shows `startup: ... leases released` and `Uvicorn running on http://127.0.0.1:8800`.
2. **Localhost only, logins required:**

       ss -ltnp | grep 8800                                   # 127.0.0.1:8800 only, never 0.0.0.0
       curl -s -o /dev/null -w "%{http_code}\n" http://127.0.0.1:8800/api/queue              # 401
       curl -s -o /dev/null -w "%{http_code}\n" -H "Tailscale-User-Login: <you>" http://127.0.0.1:8800/api/queue   # 200

   From the PC: `curl -m 5 http://<server>:8800/api/queue` must **fail to connect**.
3. **Through Tailscale, in a browser** (on `<site>`):
   - the PWA loads, and the library lists as many novels as the report's `works` count;
   - Strongest Abandoned Young Master shows 2,392 chapters, as do the counts for two or three
     other novels you know;
   - a chapter with audio plays, and seeking works;
   - the queue loads;
   - **drag-to-reorder:** drag a novel to a new place, reload the page; the new order stays;
   - `<site>/api/v2` shows your login as `user`.
4. **Check for updates** on Strongest Abandoned Young Master. It finishes with no new chapters,
   because the novel's last chapter, 2,392, is its finale. Before the URL backfill this check failed.

## 6. The worker (15 min)

1. Port, on the PC: `nvidia-smi` (GPU free enough?), then
   `python -m readaloud.apps.worker --config config.worker.yaml`.
   Check: the log shows the worker leasing (or waiting) without errors; `<site>/api/worker` lists
   it (its `worker_id`, `engine_state`, `paused: false`).
2. **One real chapter end to end:** queue a novel that has a chapter waiting for translation (or
   add the next chapters of a novel you follow). Watch it go `scraped` → `translated` →
   `audio_ready` in the PWA; vLLM starts (about 1-2 minutes the first time) and narration follows.
   Play the new chapter.
   Check: it plays, and its `.align.json` exists next to the MP3 under `/data/audio/`.
3. **Gaming mode:** `scripts\gaming.bat on`. Then `scripts\gaming.bat status` shows paused,
   vLLM sleeps and VRAM drops by about 17 GB. Then `scripts\gaming.bat auto`, and work resumes.

## 7. Alan checks his library on his phone

His novels, his listened marks and his place in each are there; a chapter plays from where he left
off. This is the last check. When it passes, the cutover is done; the rollback window starts.

## 8. Rollback (about 10 min)

**Anything done in the new system during the rollback window is lost on rollback:** chapters
fetched, translated or narrated, listened marks, progress, notes, rules. (The new audio files stay
on `/data` but nothing points at them.) The old database comes back exactly as it was at step 2.3.

1. Port: stop the new worker (Ctrl+C), and check vLLM has stopped (`nvidia-smi`).
2. Alan: `systemctl stop read-aloud`
3. Keep the migrated database aside and put the backup back:

       cd /opt/read-aloud/data
       mv audiobooks.db /root/audiobooks-<date>-migrated.db
       rm -f audiobooks.db-wal audiobooks.db-shm
       cp /data/audiobooks-<date>-cutover.db.bak audiobooks.db

   Check: `sqlite3 audiobooks.db "SELECT COUNT(*) FROM chapters"` prints the old chapter count
   (the table is `chapters`, not `legacy_chapters`).
4. The old code, config and unit file:

       cd /opt/read-aloud
       git reset --hard 1.0.0
       venv/bin/pip install -r requirements.txt
       cp /root/config.server.yaml.orig-<date> /opt/read-aloud/config.server.yaml
       cp /root/read-aloud.service.orig-<date> /etc/systemd/system/read-aloud.service
       systemctl daemon-reload

   Check: `systemctl cat read-aloud` shows `uvicorn app.main:app` and `Requires=redis-server.service`.
5. `systemctl start redis-server read-aloud`
   Check: `systemctl is-active redis-server read-aloud` prints `active` twice; the PWA loads on
   `<site>`; counts match the pre-cutover numbers.
6. Port: start the old worker (`start_worker.bat`); a queued chapter gets processed.

Then tell Port what failed: the migrated database (`/root/audiobooks-<date>-migrated.db`), the
reports and `journalctl -u read-aloud` are what she needs to look into it.

## 9. After the rollback window (about a week)

In this order, each as its own change:

1. Delete the 200 duplicate MP3s of the merged novels (listed in the migration report; their
   audio is the same as the winners').
2. Drop the `legacy_*` tables (a migration; take a backup first).
3. Stop and remove Redis (`systemctl disable --now redis-server`), and remove Celery from
   `requirements.txt`.
4. Remove the old `app/` package, `start.py`, `start_worker.*` and the compatibility shims that
   import from `app`.
5. **Run the service as a dedicated non-root user** (e.g. `read-aloud`): owner of
   `/opt/read-aloud/data`, write access to `/data`; `User=read-aloud` in the unit file. A
   post-cutover improvement, not part of the cutover.
6. Delete the backups older than the newest two (`/data/audiobooks-*.db.bak`).

## Open questions for Alan

1. **`tailscale serve` target:** is it `http://localhost:8800` (or `127.0.0.1:8800`)? With the
   service bound to `127.0.0.1`, a target using the machine's own LAN or Tailscale IP would stop
   working. (`tailscale serve status` shows it.)
2. **Does serve forward every path, including `/internal/*`?** The worker on the PC reaches
   the server through it once port 8800 is localhost-only. If serve forwards only `/` to the app,
   that covers it; if it's limited to `/api` and `/ws`, `/internal` needs adding (or the worker
   uses an SSH tunnel). Note that `/internal` is then reachable from every device on the
   tailnet, which is what port 8800 allows today.
3. **Is `/data` mounted before the service starts at boot?** If the share can come up late,
   The new unit file already has `RequiresMountsFor=/data` (step 3.4), so the service waits for it.
   Please confirm `/data` is a mount (`findmnt /data`); if it isn't, drop that line.
4. **Free space:** two backups of the database (a few hundred MB each after migration) on `/data`,
   and the migrated copy in `/root` during the window.
5. **Is the `sqlite3` command installed on the server?** Steps 1, 2 and 8 use it
   (`apt install sqlite3`).
6. **The real `config.server.yaml`:** the copy on Port's PC is out of date. Which settings in the
   server's file differ from the example (scraper sites, TTS voice)? They carry over in step 3.3.
7. **Anything else that touches the database or the service:** cron jobs, backup scripts, a
   second process reading the file?
8. **Python version in `/opt/read-aloud/venv`:** 3.10 or newer? (`venv/bin/python --version`; the new code uses 3.10 features)
