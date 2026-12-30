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
| Code | tag `pre-cutover-<date>` (`ff52593`; step 1.3) | `<new-tag>` (the restructure branch, merged and tagged) |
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
2. **The final dry run passed:** `docs/restructure/final_dry_run.md`, on the 2026-12-12
   production backup. 11/11 invariants, 1,251 recovered chapters, 1,251 chapter URLs filled,
   catalog owner on 122 of 122 works, two runs identical, 0 server errors on 2,335 reads. Its
   counts are the expected values in step 4.1. Tonight's dry run (step 4.1) repeats it on the
   real file and fills `/root/toc-cache-<date>`, so the real run (step 4.2) sees the same chapter
   lists.
   Check: Port has read `final_dry_run.md` and the code being deployed (`<new-tag>`) is the code
   that produced it, or newer with no migration changes.
3. **Tag what is running now**, so rollback has an exact target:

       cd /opt/read-aloud && git describe --tags --always && git status --short

   **Found on 2026-12-30:** production is not on `1.0.0` but two commits past it (`ff52593`, the
   offline banner, now merged into the new code too). So tag it: `git tag pre-cutover-<date>`, and
   use that tag in section 8.
   Check: the tag points at the running commit and no tracked file is modified (`config.server.yaml` and
   `data/audiobooks.db` are gitignored and don't show).
   Never run `git clean` or `git add -A` in this folder: it holds untracked files that
   the running site needs and git doesn't ignore.
4. **Not during the share's weekly restart:** the file server behind `/data` restarts around
   **Sunday midnight**, and a cron job then restarts read-aloud. Do the cutover **any evening
   except Sunday**; on a Saturday, finish (including a rollback, if one is needed) well before
   midnight. That way `/data` can't drop out mid-migration and the cron restart can't fire
   during it.
   Check: it isn't Sunday, and `findmnt /data` shows the share mounted.
5. **Save the files rollback restores:**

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
3. **Production config** `/opt/read-aloud/config.server.yaml`. Build it from `config.yaml.example`
   (copy it, then edit), with these differences from today's file (Alan's answer 6):

   | Setting | Today | New |
   |---|---|---|
   | `server.database_path` | `./data/audiobooks.db` (relative) | `/opt/read-aloud/data/audiobooks.db` (absolute) |
   | `server.host` | `0.0.0.0` | `127.0.0.1` |
   | `server.require_login` | (not read by the old app) | `true` |
   | `celery:` section | local Redis | **removed** (nothing uses it; the old app's defaults cover rollback, which restores the old file anyway) |
   | `internal_api.token` | (none) | the token from step 3.2 |
   | site aliases, `ttkan.co: use_browser: true` | as today | **kept** (they're in the example now) |
   | `tts:` voice and speed | as today | **kept** (the voice of new renders) |

   The parts that matter:

   ```yaml
   server:
     require_login: true                                 # /api refuses requests with no Tailscale login
     data_dir: /data                                     # the shared drive
     database_path: /opt/read-aloud/data/audiobooks.db   # absolute; local disk
     host: 127.0.0.1                                     # tailscale serve proxies to localhost:8800
     port: 8800
   database: {cache_mb: 256, mmap_mb: 1024}              # mmap is fine: the database is on local disk
   internal_api:
     token: <the token from step 3.2>
   scraper:
     sites:
       funs.me:
         aliases: [fun8.us]
         # ...selectors as in the example
       ttkan.co:
         aliases: [tw.ttkan.co, cn.ttkan.co, wa01.com]
         use_browser: true
         # ...selectors as in the example
       # dxmwx.org, ixdzs8.com, piaotia.com as in the example
   # tts (today's voice), translation_models, translate_stage, validation, queue: as in the example
   ```

   The server sends the translation settings to the worker with each job, so those sections
   belong in the server's file. Check:

       venv/bin/python -c "from readaloud.base.config import load_settings as L; s = L('/opt/read-aloud/config.server.yaml'); print(s.server.require_login, s.database_path(), s.data_dir(), s.active_model().model_id, len(s.internal_api.token or ''))"

   prints `True /opt/read-aloud/data/audiobooks.db /data Qwen/Qwen2.5-7B-Instruct-AWQ 43`, and
   `venv/bin/python -c "from readaloud.base.config import load_settings as L; s = L('/opt/read-aloud/config.server.yaml'); print(s.scraper.sites['funs.me'].aliases, s.scraper.sites['ttkan.co'].aliases, s.scraper.sites['ttkan.co'].use_browser)"`
   prints `['fun8.us'] ['tw.ttkan.co', 'cn.ttkan.co', 'wa01.com'] True`; `grep -c celery config.server.yaml` prints `0`.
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
   - **`RequiresMountsFor=/data`** (confirmed: `/data` is a network share): the service waits
     for the shared drive to be mounted, and won't start without it, instead of serving a library
     whose audio files are missing. After the file server's weekly restart, the cron job restarts
     the service (step 5.5).
   - **No Redis dependency:** the new worker long-polls the server; nothing uses Redis. Redis
     itself stays installed and running until the rollback window closes, because `1.0.0` needs it.
   - **New entry point**, with the config path **absolute** (a relative path depends on the
     folder the service starts in).
   - **`--host 127.0.0.1`:** `tailscale serve` proxies to localhost, so the app only needs to
     listen there. Nobody can then reach port 8800 directly and fake a `Tailscale-User-Login`
     header. (Confirmed: serve targets `localhost:8800`.)
   - **`RestartPreventExitStatus=78`:** the new server refuses to start, with exit code 78, if
     the database is missing, unmigrated, or given as a relative path. Without this line,
     `Restart=always` would retry every 5 seconds forever; with it the service stays down and
     `journalctl` shows why.

   Then: `systemctl daemon-reload` (don't start it yet).
   Check: `systemctl cat read-aloud` shows the new `ExecStart`; `systemctl is-active read-aloud`
   still prints `inactive`.
5. **Code and worker config on the PC.** Port, with the old worker stopped (step 2.1): check out
   `<new-tag>` in the PC's clone and run `pip install -r requirements.txt` in its venv. Then edit
   `config.worker.yaml` (gitignored):
   - `translation_models` and `translate_stage`: copy both sections from `config.yaml.example`. The
     worker builds its vLLM command from the active profile and exits at startup without one.
   - `worker.vllm.hf_cache` and `worker.vllm.token_block_file`: the values the dress rehearsal's
     config used (`dev-data/work/<rehearsal>/config.yaml`). vLLM starts offline, so the model must
     already be in that cache. Without the token block file the worker still runs, but Chinese
     leaks are only caught by validation.
   - `server.data_dir`: the shared drive as the PC sees it, unchanged from today.
   - `internal_api.base_url`: **the serve URL `<site>`**. Serve forwards every path, `/internal`
     included (Alan, answer 2). Direct access to `http://<server>:8800` over the server's
     Tailscale IP **stops working after the cutover, by design**: only localhost reaches port 8800.
   - `internal_api.token`: the same token as the server's (step 3.2). `scripts\gaming.bat`
     needs it too, and reads `config.yaml` unless it gets `--config config.worker.yaml`.
   - `worker.vllm`: vLLM listens on `127.0.0.1` only. This is fixed in the adapter, not a setting.
   - `worker.render_loops: 2` (PERF_LOG, phase 2b).

   Check: `python -c "from readaloud.base.config import load_settings as L; s = L('config.worker.yaml'); print(s.internal_api.base_url, s.worker.render_loops, len(s.internal_api.token or ''), s.data_dir(), s.active_model().model_id, s.worker.vllm.hf_cache, s.worker.vllm.token_block_file)"` (token length 43, nothing empty), and the
   token matches the server's: `scripts\gaming.bat status --config config.worker.yaml` answers instead of 401 once the server runs (step 6).

## 4. Migrate (about 5 min)

**Measured** on the 2026-12-12 production backup (`final_dry_run.md`): the full migration,
0000–0008, takes **about 50 s** with the chapter lists fetched live, and 23 s when they come from
the `--toc-cache` the dry run filled. Allow 5 minutes for both runs plus reading the reports.

1. **Dry run on the real file** (rolls back; nothing changes):

       cd /opt/read-aloud
       venv/bin/python -m readaloud.apps.cli.migrate --db /opt/read-aloud/data/audiobooks.db \
           --legacy-novels /data/novels --config /opt/read-aloud/config.server.yaml \
           --toc-cache /root/toc-cache-<date> --catalog-owner <alan-login> \
           --report /root/migration-<date>-dry.json --dry-run

   Check: exit code 0; `applied` lists `0000` through `0008`; every entry under
   `import.invariants` has `"ok": true` (11 of 11); the console prints
   `catalog owner: <alan-login> (given (catalog_owner)), applied to 122 of 122 works`.
   Then compare the report with the final dry run on the 2026-12-12 backup:

   | Report key | Expected (Dec 12 backup) | May drift? |
   |---|---:|---|
   | `import.counts_before.novels` / `.chapters` | 125 / 135,701 | only if novels or chapters were added since |
   | `import.counts_before.playback_state` / `.notes` | 118 / 4 | a little, with use |
   | `import.counts_before.listened_chapters` | 14,797 | **yes**, grows as Alan listens |
   | `import.counts_after.works` / `.work_sources` / `.library_entries` | 122 / 122 / 122 | only if novels were added |
   | `import.counts_after.sections` | 129,619 | only if chapters were scraped |
   | `import.counts_after.renders` | 56,026 | **yes**, grows with chapters narrated since |
   | `import.counts_after.listened_sections` / `.progress` | 14,770 / 116 | **yes** (listening) / a little |
   | `import.counts_after.users` | 1 | no |
   | `import.merges` | 3 pairs (funs.me 2462, 1333, 1978) | no |
   | `import.orphans.chapters_of_missing_novels` | 3 novels, 3,203 rows | no |
   | `import.orphans.listened_dropped` | 2 | no |
   | `import.alias_domains.merged_into_canonical` / `no_canonical_twin` | 0 / 0 | only if a novel was added on an alias |
   | `recovered.total_recovered` | 1,251 (1,249 + 1 + 1) | no |
   | `url_backfill.total_filled` / `total_unmatched` | 1,251 / 0 | no |
   | `visibility.applied_to` / `works` | 122 / 122 | only if novels were added |
   | `import.invariants.audio_ready_sections_have_renders.mp3_missing` | 0 (of 56,026 checked) | the checked count grows with narration |

   The rows marked "yes" grow with use between Dec 12 and the cutover. The old worker keeps
   narrating and Alan keeps listening, so a larger `renders` or `listened` count is expected. The
   rest should match exactly. A mismatch there, or any count that's *smaller*, means stop and
   look before continuing.
   **Confirm the catalog owner is Alan's Tailscale login before continuing.** Migration 0008 records
   it as the user who added every existing work. Without `--catalog-owner` it guesses the most
   active user and says `guessed`; on the dev copy the guess was Alan's login, but pass it
   explicitly here.
   Any invariant failing, or a count that differs and can't be explained by use since the Dec 12
   backup: **stop and roll back** (nothing has changed yet, so just start the old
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

5. **The weekly restart cron job** still restarts the right service: `crontab -l` (and
   `/etc/cron.d/`) shows the job, and it runs `systemctl restart read-aloud`, the unit name the
   cutover keeps. Nothing in the job should start `uvicorn app.main:app` or Redis-dependent
   commands directly.
   Check: the job's command names `read-aloud`; `systemctl cat read-aloud` shows the new unit.

   **What happens when the share drops out** (tested; `tests/compat/test_share_outage.py`):
   - The server: `RequiresMountsFor=/data` keeps it from starting without the share. If the
     share disappears while it runs, every result whose files can't be written or read fails as
     a whole (one database transaction): the job stays leased, nothing is marked done, and the
     lease expires back to pending (10 minutes for translate and render). A narration result is
     only recorded once the server can see its MP3 on the share with the reported size, and its
     timing file; otherwise it answers 503 and records nothing.
   - The worker: a failed write is reported as a retryable failure. MP3 and timing files are
     written under a temporary name and renamed, so a half-written file never sits under a final
     name. A failed report to the server leaves the lease to expire and the work is redone.
   - The cron restart releases every lease at startup, so leased work goes straight back to
     pending.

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
3. **Gaming mode:** `scripts\gaming.bat on --config config.worker.yaml`. Then the same command
   with `status` shows paused, vLLM sleeps and VRAM drops by about 17 GB. Then the same with
   `auto`, and work resumes.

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
       git reset --hard pre-cutover-<date>
       cp /root/config.server.yaml.orig-<date> /opt/read-aloud/config.server.yaml
       cp /root/read-aloud.service.orig-<date> /etc/systemd/system/read-aloud.service
       systemctl daemon-reload

   No `pip install`: the cutover on 2026-12-30 didn't change the server's packages, and the full
   `requirements.txt` includes CUDA PyTorch, too big for its disk.

   Check: `systemctl cat read-aloud` shows `uvicorn app.main:app` and `Requires=redis-server.service`.
5. `systemctl start redis-server read-aloud`
   Check: `systemctl is-active redis-server read-aloud` prints `active` twice; the PWA loads on
   `<site>`; counts match the pre-cutover numbers.
6. Port: check out `1.0.0` on the PC (newer versions of `start_worker.py` start the new worker), then
   start the old worker (`python start_worker.py`); a queued chapter gets processed.

Then tell Port what failed: the migrated database (`/root/audiobooks-<date>-migrated.db`), the
reports and `journalctl -u read-aloud` are what she needs to look into it.

## 8b. During the rollback window: after the first weekly restart (Monday morning)

The first Sunday-midnight restart of the file server is the real test of the share recovery
described in step 5.5. The next morning:
- `systemctl status read-aloud` is active and started after the restart (`journalctl -u read-aloud
  --since "sunday 23:00"` shows the stop, the wait for `/data`, and a clean start: `startup: ...
  leases released`, no `refusing to start`).
- `<site>/api/worker` lists the worker, not paused, and it has picked work up again: queued
  chapters went on to `translated` / `audio_ready` after the restart.
- No chapter is stuck: none `audio_ready` without playable audio (play the newest two), and the
  queue has no lease older than its timeout (`sqlite3 ... "SELECT COUNT(*) FROM jobs WHERE
  state = 'leased' AND lease_expires_at < datetime('now')"` prints `0`).
- Anything else wrong: note it before the window closes, since rollback is still possible.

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

## Questions for Alan: answered (2026-12-12)

1. **`tailscale serve` target:** `localhost:8800`. Confirmed, so `--host 127.0.0.1` stays.
2. **Serve forwards every path, `/internal` included.** The worker uses the serve URL `<site>`
   (step 3.5). Direct access to `http://<server>:8800` over the server's Tailscale IP **stops
   working after the cutover, by design**: only localhost can reach port 8800. The worker token
   (step 3.2) is what keeps `/internal` closed to the rest of the tailnet.
3. **`/data` is a network share whose file server restarts weekly;** a cron job on the server
   restarts the read-aloud service afterwards. `RequiresMountsFor=/data` stays in the unit file.
   The restart is **around Sunday midnight**: the cutover is any evening except Sunday, done well
   before midnight on a Saturday (step 1.4). Step 5.5 confirms the cron job still targets
   `read-aloud` and describes what happens when the share drops out; section 8b checks the
   service and worker after the first weekly restart.
4. **Free space for backups:** enough.
5. **`sqlite3`:** installed.
6. **The real server config** differs from the example in: site aliases (`funs.me`: `fun8.us`;
   `ttkan.co`: `tw.ttkan.co`, `cn.ttkan.co`, `wa01.com`), `ttkan.co: use_browser: true`, a relative
   `database_path`, `host: 0.0.0.0` and a `celery` section. The new config in step 3.3 keeps
   the aliases and site settings and drops the rest. The aliases are now in `config.yaml.example`
   too, with a test that each one reaches the right site module.
7. **Nothing else touches the database.**
8. **The server's Python is 3.10 or newer.**

