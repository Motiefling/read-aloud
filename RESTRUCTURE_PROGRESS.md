# Restructure phase 2b, part 2 (alias dedup, reliable tests, final dry run): report

Branch `restructure/phase-2b`, pushed (normal push). `main` untouched, no PR. Nothing in production
changed: the Dec 12 backup was copied from the shared drive (never opened in place), and the
production `novels` folder was only listed.

## Alias domains count as the same work (D16)

- **How:** `core/sources/identity.py` maps alias host → canonical host before building a work's
  identity. The map comes from config (`ScraperSettings.alias_map()`: `fun8.us` → `funs.me`;
  `tw.ttkan.co`, `cn.ttkan.co`, `wa01.com` → `ttkan.co`), so there's no per-domain code; removing
  an alias from config undoes it.
- **Where it applies:** adding a URL (the compat "Add novel" route and `/api/v2` `POST /library`)
  finds the existing work instead of creating a second copy. The migrate CLI passes the map to
  the import, which merges alias duplicates with the existing rule (more audio wins, listened
  marks combined, latest progress wins) and lists them under `import.alias_domains`, together
  with alias-domain works that have no canonical twin.
- **Tests:** `tests/unit/persistence/test_alias_identity.py` covers:
  - alias URLs → canonical identity;
  - non-alias domains unchanged;
  - the map built from config;
  - a migration merging an alias duplicate, and keeping the copies apart without aliases;
  - adding by an alias URL through both routes returns the existing work.
- **Existing works merged: 0.** No work in the production data was added through an alias domain.

## Gaming-mode tests made deterministic

- **Why they were flaky:**
  - the worker read the real clock for gaming mode's 300 s hold and its settle windows;
  - it slept for real (2 s after unloading Kokoro, 1–10 s in its loops);
  - the tests ran its threads against wall-clock waits.
  Under load, a control tick could land outside a window.
- **Fix:**
  - The worker and engine manager take an injectable `clock` and `sleep`; production defaults are
    unchanged.
  - One step of each loop is a method (`translate_once`, `render_once`).
  - The two tests drive the worker step by step on a fake clock: no threads, no real sleeps, no
    long polls.
- **They check more than before:** the hold exactly (still paused at 299 s, resumed at 301 s), no
  lease taken while paused, every loop paused and every engine unloaded, vLLM put to sleep and
  then woken, and the manual toggle. A separate test checks that `run()` starts one thread per
  loop.
- **5 full-suite runs in a row with CALVIN on the GPU:** 392/392 passed each time (96–100 s per
  run). The two tests went from about 70 s to about 9 s.

## Final dry run (`docs/restructure/final_dry_run.md`)

- **Backup:** `N:\Read-Aloud\audiobooks-2026-12-12.db.bak`, the newest, copied to `dev-data/final/`
  (byte-identical, SHA-256 checked). Every run used a fresh copy of that copy.
- **Duration:** migrations 0000–0008 take **50 s** with the chapter lists fetched live, and 23 s
  from the list cache.
- **Two runs:** reports and all 33 table digests **identical**.
- **Invariants:** **11/11 pass**, including all 56,026 MP3s found by listing the production folder.
- **Checks:**

  | Check | Result |
  |---|---|
  | Catalog owner | the given login (the catalog owner, Alan), applied to 122 of 122 works |
  | Users | 1 (the catalog owner); nobody else has a library, so Port's is empty |
  | Recovered chapters of Strongest Abandoned Young Master | all 1,249 (1144–2392) present, with web addresses; 1,251 recovered in all; 0 sections anywhere without a URL |
  | "Check for updates" on that novel | done, 0 new chapters (1 page fetched) |
  | Read requests on the migrated copy | 2,335 compat and `/api/v2` reads over 122 works, **0 server errors** (the 404s are files that live only on the share, and the one novel without chapters) |

- **Differences from the Dec 7 run, all explained by use since:**
  - 559 chapters narrated (renders 55,467 → 56,026, translate jobs −559, stage records +1,678);
  - 1 more chapter in error;
  - 89 more listened marks;
  - 2 more notes and 1 more old job;
  - one fewer "completed but queued" novel.
- **Unchanged since Dec 7:** works, sections, merges (3 pairs), orphans (3,203 chapter rows of 3
  deleted novels; 2 listened marks).

## Cutover checklist

`CUTOVER.md`, step 4, now has the measured time and a table of the exact report values to expect,
marking which ones drift with use (renders and listened marks grow as Alan listens and the old
worker narrates). Every other value should match exactly.

## Ready?

**Yes: I'd call the cutover ready.** Every check passed on the real data, the runs are
reproducible, the tests are reliable, and the checklist has the numbers. Still open:
- **For Port:** the deploy needs the code at a tag. Merge `restructure/phase-2b` into `main`
  (through a PR) and tag it (e.g. `2.0.0`), per CUTOVER step 3.1.
- **For Port and Alan:** confirm the alias domains share the main sites' book ids. Nothing in the
  data depends on it today (0 alias works); if one doesn't, remove it from config.
- **For Alan:** pick an evening other than Sunday (the share restarts around Sunday midnight); on
  the night, follow CUTOVER.md.

## Commits (part 2)

`7ad444b` checkpoint · `2bde629` alias dedup · `52aaa3f` deterministic gaming tests · `c90d909`
checkpoint · `c02d47b` final dry run · `4af7fd0` CUTOVER counts · `10c6837` DESIGN_LOG D18 ·
and this report.

---

# Restructure phase 2b, part 1b (follow-ups, history cleanup, push): report

**Pushed:** `restructure/phase-2b` is on GitHub with upstream tracking. It carries the whole
phase 0–2b chain, 61 commits on top of `main`. No other branch was pushed, `main` is untouched,
and no PR was opened. Production was not touched; the dev checks ran on copies under
`dev-data/work/`.

## Port's answers, built

- **Worker token (D13):**
  - Every `/internal/*` request needs `Authorization: Bearer <internal_api.token>`. A missing
    or wrong token gets 401, compared in constant time.
  - The same setting goes in the server's and the worker's (gitignored) config.
    `config.yaml.example` has a placeholder and the one-line command to generate a token.
  - The worker sends it on every call, long-polls included, and so does the gaming command.
  - In production the server refuses to start (exit 78) with no token, the placeholder, or
    fewer than 16 characters.
  - CUTOVER.md: generate it once (step 3.2) and put it in both configs before starting either side.
  - Tests: `tests/compat/test_worker_token.py` covers no token, a wrong one, the right one, the
    worker's calls, the gaming command and the startup refusal.
- **Re-add on play (D11):**
  - Saving playback progress or marking a chapter listened unhides a hidden library entry (its
    marks kept) or creates a missing one, through the compat routes and `/api/v2` alike.
  - It's done in the library repository, so every caller gets it.
  - `tests/compat/test_readd_on_play.py`. **No snapshot changed**; none regenerated.
- **Catalog owner (0008):**
  - `migrate --catalog-owner <login>` sets who added the existing works. An unknown login is
    refused.
  - The report and the console name the chosen login, whether it was given or guessed, and how
    many works it covers.
  - **On a fresh dev copy the guess is Alan's login, for 122 of 122 works.** It's the only user
    left after the import.
  - CUTOVER.md passes it explicitly and has Alan confirm the line before continuing.
- **`RequiresMountsFor=/data`** is in the new unit file and its diff, now confirmed by Alan.
- **Deferred items in DESIGN_LOG:**
  - D14: narration as separate processes, post-cutover; gaming mode must pause every process.
  - D15: a non-root service user, post-cutover.

## Alan's answers (in CUTOVER.md, "Questions for Alan: answered")

- **Serve:** it targets `localhost:8800` and forwards every path. The worker uses the serve URL;
  direct access to port 8800 stops at the cutover, by design.
- **The share's weekly restart** is around Sunday midnight. So:
  - the cutover is any evening but Sunday, finished well before midnight on a Saturday;
  - the checklist confirms the restart cron job still names `read-aloud`;
  - new section 8b checks the service and the worker after the first weekly restart in the
    rollback window.
- **Recovering from the share dropping out**, tested in `tests/compat/test_share_outage.py`, with
  two fixes:
  - **The server records a narration only once it can see the MP3, with the size the worker
    reported, and its timing file.** Otherwise it answers 503 and records nothing; the lease stays
    and is retried.
  - The timing file is now written under a temporary name and renamed.
  - Also tested: a result whose files can't be written fails whole and its lease comes back; a
    failed write on the worker is a retryable failure, with no file under its final name.
- **Production config:** CUTOVER step 3.3 gives it in full: absolute database path, `127.0.0.1`,
  no `celery` section, the token, and the site aliases and settings kept.
- **Site aliases** are in `config.yaml.example`. `tests/unit/sources/test_aliases.py` checks that
  each one (`fun8.us`; `tw.ttkan.co`, `cn.ttkan.co`, `wa01.com`) reaches the right module, as the
  old scraper does, and that ttkan.co needs a browser.
- **New open item D16 (for Port):** a work's identity, which is what dedup uses, still uses the
  URL's own host. Adding a novel by its alias address would create a second copy. The old app
  does the same.

## History rewrite

- **Backups (local only, kept):** `backup/phase-{0,1,2a,2b}-before-rewrite`. An old April
  filter-repo run's state was moved aside to `.git/filter-repo-2026-04-15`, not deleted.
- **What was rewritten:** `git filter-repo --replace-text` on `origin/main..` each of the four
  restructure branches.
- **Every other ref unchanged:** `main`, `1.0.0`, the backups, the other local branches and the
  remote-tracking refs (checked against a list of every ref taken before).
- **phase-2b's final tree is identical to its backup's,** with all 57 commits kept. phase-0, 1
  and 2a differ from their backups only in the replaced lines, because their tips still held
  those strings.
- **Scan of `git log -p origin/main..`** (file content and commit messages, including the commits
  made after the rewrite): **0 hits.** The commit author email is the one already public on
  `main`.
- **Quoted hashes:** 54 in RESTRUCTURE_PROGRESS.md and the checkpoint were updated from
  `.git/filter-repo/commit-map`. This run's first commit (part 1's `05d238d`) is now `650f0c8`,
  and part 1's report (`c03ceba`) is `d02e40f`.

## Tests

The full suite passes: 381 of 383 in one run. The two failures were the gaming-mode end-to-end
tests, which passed on rerun (3/3, then 1/1). One of them is the timing-sensitive test from phase
2a, and it fails more often while CALVIN is using the GPU and the CPU is busy. The old app's
`test_tts.py` has its one failure from before phase 0.

## Commits (part 1b, new hashes)

`1193479` checkpoint · `735c195` worker token · `312fbaa` re-add on play · `78b7f5f` catalog owner
· `6daffe3` mount wait · `a9e6ec3` deferred items · `34b37f4` checkpoint · `daed858` Alan's answers,
aliases, share safety · `dbb828f` hashes remapped · `6585ea8` checkpoint · and this report.

## `perf/engine-bench`: deleted from GitHub

It held two of the flagged commits publicly (cleaned copies are in `restructure/phase-2b`). With
Port's go-ahead it was deleted from `origin`; the local branch is kept.

---

# Restructure phase 2b, part 1 (finishing work, catalog, cutover checklist): report

Branch: `restructure/phase-2b` (from `restructure/phase-2a`), 14 commits. **Not pushed**: the
pre-push scan found personal details in older unpushed commits (section "Push" below). Nothing
merged, `main` untouched, production, the home server and `N:\Read-Aloud\novels` untouched;
`novels - Dev Copy` not used. All runs on copies under `dev-data/work/`. GPU work was done with
nothing else on the GPU; VRAM back to the desktop's ~2.9 GB afterwards.

## Narration loops (step 1)

Same 20 dev chapters (15,167 s of audio) each run; render-only worker; 16 runs, 0 failures.
PERF_LOG 2026-12-12 has the figure.

| Setup | Runs | Chapters/min | vs 1 loop | Extra VRAM | GPU busy |
|---|---:|---:|---:|---:|---:|
| 1 loop | 4 | 3.6–3.9 | 1× | 2.4–2.7 GB | 27–29% |
| 2 threads | 4 | 4.3–4.6 | 1.2× | 3.1–3.3 GB | 31% |
| 3 threads | 4 | 4.5–5.0 | 1.3× | 3.8–4.0 GB | 32–34% |
| 2 processes | 2 | 6.7 | 1.8× | 4.5 GB | 60% |
| 3 processes | 2 | 5.2–5.3 | 1.4× | 6.1 GB | 52% |

- **Default `worker.render_loops: 2`** (threads, each with its own Kokoro): +20% for +0.8 GB.
  A third thread adds ~10% for another 0.8 GB.
- Threads scale poorly because they take turns on Python's interpreter lock; **two worker
  processes give 1.8×** (open question 1).
- **`tts.cpu_threads: 1`** (new, default 1): PyTorch's 8 default CPU threads only spin-wait on
  CUDA (80 sentences: 8.6 s on 7.6 busy cores vs 9.1 s on 0.8 cores). Same speed, ~7 cores freed.
- Gaming mode stops every loop and unloads every engine (test with 3 loops).

## URL backfill (step 2)

- funs.me's book page lists only 30 chapters; its "full list" page needs the same session and the
  book page as `Referer` (without it: HTTP 500). The adapter now fetches it that way.
- Migration **0006** (runs at cutover; needs the chapter-list lookup the migrate CLI provides) and
  `python -m readaloud.apps.cli.backfill_urls` (dry run by default) fill missing URLs by chapter
  number, lined up on the known chapters, with a title check where there's a title.
- **Fresh dev copy: 1,251 of 1,251 filled, 0 unmatched** (1,249 of Strongest Abandoned Young
  Master, 1 each of two other novels). No unmatched list to report.
- **Chapter 2,393 doesn't exist:** the site lists 2,392 chapters plus a prologue, and chapter 2,392 is
  titled "（大結局）", the finale; its page has no "next" link. "Check for updates" through the
  acquire pool now finishes cleanly with no new chapter (before: it failed). Live requests: the
  chapter lists (book page + full list per novel) and 1 chapter page.

## Drag-to-reorder (step 3)

`pwa/sortable.min.js` was **corrupt**: two edits against the official SortableJS 1.15.6 build, a
stray `}` (the syntax error) and a `?` turned into `&&`. Version and path were right. Replaced
with the official build (byte-identical). Headless Chromium against the new server, dragging
the last queued work to the top and reloading:

| File | CDN | Result |
|---|---|---|
| old | blocked | page error, `Sortable` undefined, drag fails |
| old | reachable | works via the page's CDN fallback |
| fixed | blocked | no error; reordered, and the order is saved across a reload |

So in production, drag worked only on devices that could load the CDN copy.

## `/api/v2` (step 4, and the catalog addendum 6b)

**Exists:**
- the catalog: browse with filters (text, kind, site, language, on or off my shelf, paging), and
  share or unshare a work;
- works; sections (paged, with stage states, computed status and the latest render); a section's
  active jobs; renders (MP3 and alignment file); the queue;
- the user's library: list it, add by id or by URL, remove (hidden, not deleted), get and save
  progress;
- OpenAPI docs at `/docs` and `docs/api/v2.md`;
- 16 contract tests, comparing v2 with the compat routes on the same data.

**Every v2 route hides other users' private works** (they answer 404). Adding a URL that's
already in the catalog only creates a library entry: no fetching, no jobs, no queueing (tested).

**Marked unfinished** (`GET /api/v2` lists them):
- adding new works and fetching more chapters
- queue changes
- retry, re-translate and re-narrate
- listened marks, tags, notes, rules and settings
- voice presets
- section text for read-along
- live events
- status in the new vocabulary

**Schema changes (for Port's review):**
- **0007** adds `library_entries.removed_at`, so removing from a library hides the entry and
  re-adding brings back its progress and marks.
- **0008** adds `works.visibility` and `works.added_by`. Migrated works become `catalog`, added
  by the main listener, found from the import's record of the most active user, so no login
  appears in the code.

DESIGN_LOG D12 refines decision 2; the CLAUDE.md rows are updated. The current PWA is unchanged.

## Production config safety (step 5)

- The new server **refuses to start (exit code 78)** if the database file doesn't exist (it opens
  it read-only to check, so it never creates one), isn't a database, has pending migrations, or
  (in production) `database_path` or `data_dir` is relative.
- The unit file has `RestartPreventExitStatus=78`, so a refusal doesn't restart-loop.
- New databases only via `migrate --create`.
- Tested, including the real `python -m readaloud.apps.server` on a missing path: exits 78,
  prints why, and no file appears.
- `config.yaml.example` shows the layout with generic paths: database on local disk
  (`/opt/read-aloud/data/audiobooks.db`, absolute), `data_dir: /data`, bind `127.0.0.1`.

## Cutover checklist (step 6)

`docs/restructure/CUTOVER.md`:
- the steps, each with a check;
- the new unit file in full, plus a diff against today's;
- the worker's config change;
- rollback (about 10 minutes, to tag **`1.0.0`**; the handoff said `1.0`, and the real tag is
  `1.0.0`);
- cleanup after the window.

Filled-in values from `deploy.bat` are in the gitignored `CUTOVER.local.md`.

**Open questions for Alan** (end of the checklist):
1. Is the `tailscale serve` target `localhost:8800`?
2. Does serve forward `/internal/*`? Once 8800 is localhost-only, the worker must reach the
   server through it.
3. Is `/data` mounted before the service starts?
4. Is there free space for the backups?
5. Is the `sqlite3` command installed?
6. Which settings in the real `config.server.yaml` differ from the example?
7. Do other jobs touch the database?
8. Is the venv's Python 3.10 or newer?

## Push (step 7): blocked

`git log -p origin/main..HEAD` (49 commits) has **18 hits in 7 older commits**:
- the PC's hostname: the old CLAUDE.md, two test files and a bench config;
- home paths with the username: the old CLAUDE.md, `bench/engines.py`, `bench/run_bench2.py`,
  and the CALVIN launcher path in an earlier progress report.

All were fixed in later commits, so the current tree is clean; the history isn't.

**Proposed fix, tested on a scratch clone:** rewrite only the unpushed commits with
`git filter-repo --replace-text`. Result: all 49 commits kept, `main` untouched, the final tree
byte-identical, 0 hits.

The cost: every restructure commit hash changes, so hashes quoted in the docs go stale. The
exact commands, the replacement list and the per-commit findings are in the gitignored
`docs/restructure/history_rewrite.local.md`. The alternative is to push one squashed commit
per phase. **Port decides.**

## Tests

347 pass (`tests/`, without the old `tests/test_tts.py`). That file still has its one failure
from before phase 0 (18 pass, 1 fail). The phase 2a gaming-mode end-to-end test is
timing-sensitive: it failed once under full-suite load, passed alone twice, and passed in the
next full run. No phase 0/1 snapshot was regenerated.

## Open questions for Port

1. **Narration as processes (D14):** two worker processes narrate 1.8× as fast as one; two
   threads, 1.2×. Should the worker start its render loops as subprocesses, or should we run a
   second, render-only worker?
2. **Push:** rewrite the unpushed history as proposed, or push squashed commits?
3. **Schema:** are 0007 (`library_entries.removed_at`) and 0008 (`works.visibility`,
   `added_by`) as you want them?
4. **D11:** should the old PWA bring back a removed library entry when its work is listened to?
   Today it doesn't.
5. **D13:** `/internal` through `tailscale serve` is reachable from the whole tailnet, as port 8800
   is today. Add a worker token?

## Commits (restructure/phase-2b)

`650f0c8` phase-2a leftovers · `c7aad32` checkpoint · `a7fb93a` render loops · `056d05b` URL
backfill · `a305bab` /api/v2 · `d04dd16` config safety · `7370dec` CUTOVER.md · `245b06a` catalog
· `9174a45` logs · `c777e3e` checkpoint · `097d90e` drag-to-reorder · `6fa4833` cpu_threads +
figure · `b063d15` logs · and this report.

---

# Restructure phase 2a (steps 9-13 + decisions A-F + chapter recovery): report

Branch: `restructure/phase-2a` (from `restructure/phase-1`). Nothing pushed, nothing merged, `main`
untouched. Production, the home server and `N:\Read-Aloud\novels` were not touched; `novels - Dev Copy`
was only listed. All runs used copies under `dev-data/work/` (gitignored). The hourly wake-up was
deleted at the end. CALVIN was stopped at Port's request for the night's GPU work and relaunched
afterwards (port 8765 listening again, 01:2x).

## Steps and how each was verified

| Step | Verified by | Result |
|---|---|---|
| 9 acquire pool | live: 5 new chapters of 766e02c8 into a dev DB copy, each page also parsed by the old scraper | 6 requests, titles + text identical, no known chapter re-fetched |
| 10 one adapter per site | recorded pages (gitignored) parsed by the new adapter and the old scraper's functions | funs.me, ttkan, piaotia, ixdzs8 identical; dxmwx answered HTTP 520 (site down): old scraper kept for it, port checked on synthetic pages |
| 11 worker + translate pool | `bench.regress` on the new path, 10 chapters x 3 seeds; end-to-end test with fakes | at least as good as the best baseline on every metric (table below) |
| 12 validate | unit tests with synthetic bad outputs + replay of the real regression failures | the Liiii loop, 63 misnumbered pairs, retry duplicates all caught |
| 13 render + alignment | one real chapter through Kokoro | 828 s audio in 15.7 s; spans monotone, contiguous, end at the audio's end |
| Gaming mode | fake-clock tests + a real 7 GB CUDA load | paused in 5 s, vLLM asleep, resumed after the hold, vLLM awake in 1.1 s |
| Dress rehearsal | 20 chapters end to end, old PWA in headless Chromium | all 20 audio_ready in 394 s; PWA lists them and plays the MP3 |

Tests: `tests/unit` + `tests/compat` + `tests/characterization`: 283 pass (the site-fixture tests skip
on a machine without the recorded pages). The old app's tests: 48 pass, 1 fails as before phase 0.
No phase 0/1 snapshot was regenerated in this phase.

## Status speed (decision A)

Status stays computed, now in one SQL `CASE` (tested equal to the Python rules for all 192 fact
combinations), with three covering indexes (migration 0003) and page cache + mmap per connection.

| Route (real data) | Old app | Phase 1 | Now |
|---|---:|---:|---:|
| `/api/queue` | 55 ms | 563 ms | **106 ms** |
| 6,500-chapter list | 41 ms | 290 ms | **75 ms** |
| `/api/me` | 24 ms | 103 ms | 52 ms |

About 2x the old app (was 7-9x). Not stored per chapter (see open question 1).

## New translate path vs `perf_regress_baseline.md` (P7)

| | Production | Alan's | vLLM + block | **New path** |
|---|---:|---:|---:|---:|
| Chapters failed | 3 | 1 | 0 | **0** |
| Paragraphs dropped (est.) | 8 | 0 | 3 | **0** |
| Too short at the end | 0 | 0 | 13 | **0** |
| Samples with leftover Chinese | 7/30 | 20/30 | 0/30 | **0/30** |
| Misnumbered pairs | n/a | 66 | 10 | **3** = one no-Chinese separator line, not misnumbering |
| Character loops | 0 | 1 | 0 | **0** |

Throughput: 28,662 Chinese characters (10 chapters) per seed in 12.3-14.8 s, about 2,170 chars/s,
about 70x production's ~31 chars/s, retries included. Figure: `docs/figures/new_path_vs_baseline.png`.

## Gaming mode

Measured "others' VRAM" = device use - baseline (read at start, only ever lowered) - ours (the
device-use change measured around each of the worker's own transitions); readings during our own
transitions are ignored. Limits: things not measured as ours (a load's CUDA context, Kokoro) count as
"others" (9.3 GB estimated for the 7 GB load), and a game already running at worker start sits in the
baseline (`worker.gaming.baseline_vram_mb` overrides). Real test timeline:
paused 5.3 s after the load started; in-flight work finished, vLLM slept (5.8 s) and Kokoro unloaded
43 s later (31.7 -> 11.6 GB); nothing progressed during 60 s paused; resumed 48 s after the load
stopped (45 s hold); vLLM woke in 1.1 s; work continued. Manual: `scripts\gaming.bat on|off|auto|status`
(or `python -m readaloud.apps.cli.gaming ...`), via the server's `/internal/v1/control`; `/api/worker`
for the redesigned PWA. CPU narration while paused: off by default.

## Dress rehearsal

15 recovered chapters of e03116b8 + 5 chapters of 766e02c8 acquired live. Acquire done at 14 s,
vLLM up at 67 s, all 20 translated and validated at 104 s, first audio 121 s, all 20 at **394 s**.
One section bounced once at the gate (near-duplicate) and passed on retry. The old PWA served by the
new server lists both novels and a new chapter's MP3 plays. Rendering (one chapter at a time,
11-17 s each) is now the slow stage. The page logged a JS error from `pwa/sortable.min.js`, which is
unchanged from `main` and fails a syntax check on its own: a pre-existing PWA bug.

## Chapter recovery (e03116b8)

- **Cause (bug 17):** after a server restart, the running job is marked interrupted but the novel is
  reset to queued, so processing goes on and the worker creates a new job. The PWA shows the stale
  job with Resume / **Dismiss**; Dismiss calls the cancel route, which deletes every chapter that isn't
  translated yet. The job history matches: Resume at 23:45:08 and "Cancelled by user" at 23:45:12 on
  Dec 6. Reproduced in `tests/characterization/test_restart_dismiss.py`.
- **New design:** the same steps keep all chapters (`tests/compat/test_restart_dismiss.py`);
  `tests/unit/persistence/test_no_destructive_sql.py` pins that section rows are hard-deleted only by
  the explicit "delete novel" route.
- **Migration 0004** re-attaches source files without rows: **1,251 chapters** on the dev copy
  (1,249 = e03116b8's 1,144-2,392; plus ba2fd56a ch. 5 and e71cf45b ch. 487, lost the same way).
- **Repair script for Alan: ready.** `scripts/recover_orphan_chapters.py` (dry run by default,
  `--apply`, refuses without an existing backup) found the same 1,251 on a dev copy; the old app's
  real-data smoke test ran on the repaired copy with no errors. Instructions:
  `docs/restructure/recovery_instructions.md` (includes "avoid Dismiss/Cancel until cutover").

## Changes from the proposal

- Acquire works from a per-work request table (migration 0005), not jobs in the acquire pool (a
  chapter's URL is only known after fetching the previous one); restart-safe, never deletes.
- The validate gate runs on the server when a translation arrives (before any render job exists),
  not as a leased job.
- SQLite sessions are `BEGIN IMMEDIATE` (concurrent worker results hit "database is locked").
- The gaming toggle lives on the server in memory (a restart returns to auto); the worker polls it.
- Decision D refuses only `/api`; the PWA's files and `/internal` (the worker) are exempt.
- dxmwx.org keeps the old scraper until one of its real pages is recorded.

## New open questions

1. **Status speed:** ~2x the old app now (queue 106 vs 55 ms). Good enough, or store a status per
   chapter (kept in sync on every write)? (P8)
2. **Rendering is the bottleneck** (translation ~40 s for 20 chapters, narration ~4.5 min): batch
   Kokoro or run two render pools? (P3)
3. **Recovered chapters have no source URL**, so the old "check for updates" fails for e03116b8 and the
   new acquire pool can't continue past chapter 2,392. Look the URL up from the TOC? (D9)
4. **dxmwx.org** was down (520) tonight; re-record when it's back, then drop the old scraper for it.
5. **`pwa/sortable.min.js` is broken** in the current PWA (pre-existing): fix now in production, or
   leave for the redesign?
6. The gaming setting resets to "auto" on a server restart (on purpose, so a forgotten "on" can't stop
   the queue forever). OK?

## Commits on `restructure/phase-2a`

`baaf47d` checkpoint, `9149fcf` decision A, `dec6b56` progress, `031db91` decision D, `11eb351` bug 17 +
recovery, `28d8075` progress, `dc6d4d7` step 12, `339e1a8` step 11 (stage, adapter, policy), `d9ae509`
progress, `33deea6` steps 11 + 13 (worker, render, gaming), `b0d0be9` steps 9 + 10, `d6012f7` 9 + 10
verified, `c90ab70` progress, `3ac4677` logs, `642617b` dress rehearsal, and the final report commit.

---

# Restructure phase 1 (steps 1-8): progress

Branch: `restructure/phase-1` (from `restructure/phase-0`). Nothing pushed, nothing merged.
Handoff: build steps 1-8 of `docs/restructure/PHASE1_PROPOSAL.md` section 10, then stop.
Wake-ups: session cron job (hourly at :13) re-prompts from the "Next" list; delete when done.

## Report (steps 1-8 finished; stopped before step 9)

**All eight steps are done and verified.** Nothing touched production: work ran on copies of
`dev-data/`; `N:\Read-Aloud
ovels - Dev Copy` was only listed (MP3 check) and read
(nothing written). Nothing pushed, nothing merged; `main` untouched. The hourly wake-up was
deleted at the end.

| Step | Verified by | Result |
|---|---|---|
| 1 `readaloud/base` | unit tests; old vs new config read the same YAML identically | pass |
| 2 `contracts/v1` | round-trip tests for every message, version rejection | pass |
| 3 migrations + `0001_initial.sql` | dev-DB copy: schema_version rows, new tables empty, old tables intact as `legacy_*` | pass |
| 4 import + dry-run report | 11 automated invariants on the real data, run twice on fresh copies | 11/11, runs identical |
| 5 SQLite repository | 12 unit tests on a migrated fixture + read-only smoke on migrated real data | pass |
| 6 compatibility layer | the 58 phase 0 tests run unchanged against the new app | 41 identical, 17 differ on purpose |
| 7 storage adapter | every section of the 3 dev novels read through it | 10,264 files byte-identical |
| 8 queue + `/internal/v1` | fake-clock scenarios on an in-memory store and SQLite; end-to-end through the app | pass |

Tests: `tests/unit` + `tests/compat` + `tests/characterization`: 224 pass. The old app's own
tests: 48 pass, 1 fails as before phase 0 (`test_tts.py::test_generates_and_converts`).

**Migration dry run** ([docs/restructure/migration_dry_run.md](docs/restructure/migration_dry_run.md)):

| | Before | After |
|---|---:|---:|
| Novels → works | 125 | 122 |
| Chapter rows → sections | 135,701 | 129,619 |
| Listened marks | 14,708 | 14,681 |
| Playback rows → progress | 118 | 116 |
| audio_ready chapters → renders | 55,667 | 55,467 |

- **Merges (all three pairs, decision 3):** 1978.html and 2462.html map chapter for chapter by
  URL. 1333.html's copies share no chapter URLs, so they map by number, and the loser fills
  one chapter the winner lacked (counters 299→300, 237→238). Two paused queue entries of the
  losers are dropped; 25 listened marks and 2 progress rows existed in both copies (combined;
  latest progress wins); 200 loser MP3s duplicate the winners' audio (left on disk, unused).
- **Orphans:** 3,203 chapter rows of 3 novels that no longer exist (not in the proposal's
  survey); 2 listened marks pointing at missing chapters. Both dropped and listed.
- **Invariants:** 11/11 pass, including "every section, read back in the old shape, equals its
  chapter row in all 13 columns" and "all 55,467 renders point at an MP3 that exists".
- **Two runs on fresh copies:** identical reports and identical databases (per-table SHA-256).
- **Novel status is derived now:** 42 novels read `pending` instead of the stored `completed`
  (41, all queued or paused) or `failed` (1, queued).

**Compatibility layer:** all eight routers (novels, chapters, jobs, queue, me, notes,
replacements, internal) pass; 41 of 58 snapshots match phase 0 byte for byte. The 17 that
differ do so only in the fields of one fix, listed in `tests/compat/README.md`; they live in
`tests/compat/snapshots/`, and the phase 0 goldens are untouched:
- **(a) cancel / remove-from-queue keep chapters:** `test_cancel_job`, `test_remove_from_queue`
  (the 17 scraped and error chapters stay).
- **(b) a queued novel is never `completed`:** `test_startup_rewrites_state` plus 8 others
  where a re-queued or paused novel now reads `pending`.
- **(c) partial reorder keeps positions unique:** `test_reorder_queue`.
- **Bug 12 (your decision):** `test_listened`, `test_migrate_local_state`, `test_save_playback`,
  `test_create_notes`, `test_create_rules`.
- On real data (old app on the backup vs new app on its migrated copy, 54 read calls): 46
  identical; the other 8 differ only by derived status, merged copies and orphans.

**Changes from the proposal** (all marked in it, DESIGN_LOG D2-D5): a `0000_legacy_rename`
migration (three table names collide); soft delete for works and sections; `sections.number`;
`stage_records.output_key`; `jobs.render_key` defaults to `''`; transitional `compat_*`
tables for old-API-only state; a translated chapter waits on a render job (not speech_prep);
re-adding an existing URL reuses the work instead of duplicating it; proposal rule 4 ("render
before later translations") is left to the two pools running side by side for now.

**Open questions for Port:**
1. **Speed of derived status (P8 / D4).** The 6,500-chapter list takes 290 ms (old 40 ms) and
   `/api/queue` 563 ms (old 62 ms; polled every 10 s while the queue view is open). Keep
   deriving, or store a derived status per section, updated on every write?
2. **Re-adding a URL that already exists** now reuses that work and re-scrapes it, instead of
   creating a second copy. OK?
3. **Leftovers on the shared drive** to clean up at cutover (I touched nothing): 1,256 orphan
   `.zh.txt` files of e03116b8 (rows deleted by bug 1), and the 200 unused loser MP3s.
4. **Anonymous callers after cutover:** decision 7 folds `''` and `local` into Alan, but a call
   with no Tailscale header still identifies as `local` and would see an empty library.
   0 such rows today; fine as is?

**Commits on `restructure/phase-1`:** `8acd3f3` progress file · `3bad06e` step 1 ·
`91c7ee4` step 2 · `94cb57e` step 3 · `485f945` step 4 · `3e233c1` step 5 · `1106ce9` step 7 ·
`7955608` step 6 · `d980db2` step 8 · final commit with the logs, figure and this report.

## Done
(nothing yet)

## Decisions made during phase 1
- **Bug 12 is fixed, not reproduced** (asked Port): nothing dangling is stored. Listened,
  playback and migrate ignore missing chapters/novels with the same 200 response; a note on a
  missing chapter and a rule for a missing novel return 404.

---

# Restructure phase 0: progress

Branch: `restructure/phase-0` (from `perf/engine-bench`). Nothing pushed, nothing merged.

## Morning report

**Everything finished; nothing skipped.** The GPU runs happened (shared with Port's game,
as she asked; vLLM capped at 0.6; everything I started was stopped and VRAM is back to
the game's ~3.7 GB).

- **Characterization tests:** 58 tests, 45 golden snapshots, all 54 HTTP routes + the
  websocket as three identities, writes included with the resulting DB and file changes.
  Deterministic over 4 runs. 16 current-behavior bugs recorded (list below); the worst:
  cancelling a job or removing a novel from the queue **deletes** its scraped and error
  chapter rows. Real-data smoke test: no route errors; counter drift and chapter-number
  gaps confirmed in real data. Pre-existing failure, unrelated:
  `tests/test_tts.py::TestGenerateChapterAudio::test_generates_and_converts`.
- **Regression headline** (10 chapters × 3 seeds; `perf_regress_baseline.md`):

  | | Production | Alan's fix | vLLM AWQ + block |
  |---|---:|---:|---:|
  | Chapters failed | 3 | 1 | 0 |
  | Paragraphs dropped outright (est.) | ~8 | 0 | ~3 |
  | Misnumbered paragraph pairs | n/a | 66 | 10 |
  | Samples with leftover Chinese | 7/30 | 20/30 | 0/30 |
  | Looping paragraph in output | 0 | 1 | 0 |

  1. *Does Alan's fix eliminate dropped paragraphs?* Outright drops, yes: all 34 first-pass
     misses were recovered. But content sometimes lands under the wrong number (and can
     end up duplicated), and one looping paragraph ("Liiii…", 4,096 tokens) passed its
     length-only check.
  2. *Does penalty 1.05 bring back leakage?* Yes in practice: leftover Chinese in 20 of 30
     samples vs 7 for production, as short untranslated names. Caveat: penalty and
     chunking changed together, so the cause isn't isolated. The token block makes it moot.
- **Corpus baseline:** 24 PDFs (mean coverage 85.1%, 329 suspect lines) and 6 e-books, all
  pass except Fleischmann2011, which has no text layer (OCR recovers 4,311 words).
  `bench/results/corpus_baseline/SUMMARY.md`.
- **Phase 1 proposal:** `docs/restructure/PHASE1_PROPOSAL.md`. Open questions (each with a
  recommendation inside): 1 package name (`readaloud/`), 2 one DB file or two, 3 the
  1333.html duplicate pair, 4 replacement rules shared or per user, 5 when to write
  section JSON, 6 who writes audio files, 7 migrated translations without block
  alignment, 8 voice preset for migrated renders, 9 playback speed per user or per entry,
  10 repetition penalty (recommended: 1.15 + token block).
- **Logs:** `DESIGN_LOG.md` (D1) and `PERF_LOG.md` (backfilled runs + tonight; open
  questions P1–P7), figures in `docs/figures/` from `make_figures.py`.
- **Commits on `restructure/phase-0`:** `cfdcfe4` CLAUDE.md · `b47c2cb` setup ·
  `9700313` characterization tests · `0933cea` regression runner · `8d4fc71` corpus
  baseline + proposal draft · `fb52ff7` logs · final commit with results. Nothing pushed;
  nothing merged; `main` untouched.

## Run setup

- **Wake-ups:** a session-only hourly cron job re-prompted this session; deleted at the end.
- **GPU:** Port was playing a game (3.7–7.4 GB VRAM). Per her instruction GPU runs went
  ahead anyway, vLLM capped at `--gpu-memory-utilization 0.6`. Speed numbers from tonight
  are not comparable with earlier benchmarks; leakage and coverage are.
- **Dev data** (`dev-data/`, gitignored), copied from `N:\Read-Aloud` (read-only):
  - `audiobooks.db` from `audiobooks.db.bak` (125 novels, 135,701 chapter rows).
  - Novels from `novels - Dev Copy`: `34b448b7…` (Reborn Urban Immortal Emperor, 6,500
    chapters, Alan's current), `e03116b8…` (Strongest Abandoned Young Master: the only novel
    with notes, plus 2 tags), `766e02c8…` (Urban Expert of Divine Rank, 5 chapters, full copy).
  - Decision (asked Port): C: had 34 GB free, so the two big novels got all text files but
    only their first 20 MP3s (343 MB total instead of 11.4 GB).
  - `config.dev.yaml` (gitignored) points `data_dir`/`database_path` at `dev-data/` and
    binds to 127.0.0.1. Nothing points at `N:`.

## Done

- 0. Setup: branch, `CLAUDE.md` committed, dev data, this file.
- 1. API characterization tests: `tests/characterization/` (README there). Real-data smoke
  test: `python -m tests.characterization.smoke_real_data`; report in
  `bench/results/phase0/smoke_real_data.md` (gitignored).
- 2. Regression runner `python -m bench.regress run|compare|list` (`bench/regress/`) and
  the three GPU runs (`bench/results/regress/<config>/`, gitignored; chain log there).
  Wall time: waterlock 70.6 min, production 68.1 min, vLLM 7.7 min (shared GPU).
  Report: `perf_regress_baseline.md` (local, gitignored like the other perf reports).
  The bench's vLLM server now binds 127.0.0.1 inside WSL (was 0.0.0.0); verified working.
- 3. Corpus baseline (see morning report).
- 4. Phase 1 proposal, including section 9.1 from the regression results.
- 5. Logs and figures.

## Decisions and notes

- Characterization snapshots diff the DB against the state just before each test's first
  request; startup's own rewrites are a separate snapshot.
- External side effects are stubbed and recorded, not run: Redis wake-ups, background
  scrapes and update checks (the stub says novel-short has updates), Kokoro previews
  (fixed fake samples). `PUT /api/settings/voices/select` writes a temp `config.yaml`.
- `/internal/work/next` is a GET that writes (it leases work), so the smoke test skips it.

## Current-behavior bugs found (not fixed)

Recorded as-is in the snapshots. Ordered roughly by how much they could bite.

1. **Cancelling a job or removing a novel from the queue deletes chapter rows.**
   `DELETE /api/jobs/{id}` and `DELETE /api/queue/{id}` delete every chapter not
   `audio_ready`/`translated`, including `scraped` and `error` ones (17 rows in the
   fixture). Their `.zh.txt` files stay on disk, orphaned.
2. **Cancel sets `processed_chapters` to the count of remaining rows**, translated ones
   included (28 instead of 20 audio_ready), and `total_chapters` to the same number.
3. **Deleting a chapter leaves its listened marks and notes**, and decrements
   `total_chapters` but never `processed_chapters` (deleting 2 audio_ready chapters left
   it at 20). Real data shows the drift: e03116b8 has `total_chapters` 1137 vs 1135 rows,
   `processed_chapters` 936 vs 935 audio_ready.
4. **Deleting a novel leaves its replacement rules** (pre and post) behind.
5. **Startup marks a novel `completed` if it has any audio_ready chapter**, even while
   it's still queued with unprocessed chapters (34b448b7 in real data: `completed`,
   queued, 4,814 scraped).
6. **Queue reorder with a partial list leaves duplicate positions** (two novels at
   position 1).
7. **Voice selection is global and rewrites `BASE_DIR/config.yaml` with `yaml.dump`**:
   comments and key order are lost, and it ignores `READ_ALOUD_CONFIG`, so a server
   started with `config.server.yaml` writes a different file than it read.
8. **Retrying a scrape job unpauses a paused novel** (sets `queue_status = 'scraping'`).
9. **`/internal/work/next` returns 200 with `null` when idle**; its docstring (and the
   worker's comments) say 204.
10. **The websocket never sends anything.** `notify_*` helpers in `app/api/websocket.py`
    are never called in the server process.
11. **Cancelling an already-cancelled job succeeds again** (only completed/failed refuse).
12. **No foreign-key checks on user data**: playback for an unknown novel is stored
    (200); notes can point at chapter 500 of a 5-chapter novel; rules can be scoped to a
    novel id that doesn't exist. (Listened marks and the migrate route do check.)
13. **Tags are per novel, not per user**: user B replacing tags changes them for everyone.
14. **`PATCH /internal/jobs/{id}` accepts any status string** (e.g. "banana").
15. **`PUT /api/notes/{id}` resets omitted fields**: sending only `body` clears the title
    and turns a chapter note into a book note.
16. Any user can delete any novel, rename any chapter, change any rule (no ownership).
    Expected for now (shared library), listed because phase 1 changes it.

Real-data smoke test (34b448b7, e03116b8, 766e02c8): no route errors. Beyond 3 and 5:
chapter-number gaps (7 in 34b448b7, 8 in e03116b8, from deleted chapters); 500 of
34b448b7's and all 5 of 766e02c8's audio_ready chapters show `audio_stale` (global post
rules changed after they were rendered). Slowest call: 83 ms (`/api/queue`); the
6,500-chapter list takes 78 ms.

## Outputs

- `tests/characterization/` (committed), snapshots in `snapshots/`.
- `bench/results/phase0/smoke_real_data.md` (gitignored).
- `bench/regress/` (committed); runs in `bench/results/regress/` (gitignored), comparison
  `bench/results/regress/compare_baseline.md`, report `perf_regress_baseline.md` (local).
- `bench/results/corpus_baseline/` (gitignored).
- `docs/restructure/PHASE1_PROPOSAL.md`, `DESIGN_LOG.md`, `PERF_LOG.md`, `docs/figures/`.
