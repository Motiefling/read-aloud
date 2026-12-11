# Restructure phase 2a (steps 9-13 + decisions A-F + chapter recovery): progress

Branch: `restructure/phase-2a` (from `restructure/phase-1`). Nothing pushed, nothing merged.
Wake-ups: session cron job `5d68b0a1` (hourly at :17) re-prompts from the "Next" list; delete when done.
GPU: CALVIN was stopped at Port's request at bedtime (2026-12-10 ~23:50; VRAM 20.1 -> 2.8 GB).
**Relaunch CALVIN when the GPU work is done:** `Start-Process` on
`CALVIN's launcher (CALVIN-remote.bat)`, then check port 8765 listens.

## Phase 2a status

Done:
- Decision A (4c8a94d): queue 563 -> 106 ms, 6,500-chapter list 290 -> 75 ms (old app 55 / 41). PERF_LOG, D6.
- Decision D (c08c398): /api refuses calls without a Tailscale login unless server.require_login is false.
- Chapter recovery (259958a): bug 17 cause + tests; migration 0004 recovers 1,251 chapters on the dev
  copy; scripts/recover_orphan_chapters.py + docs/restructure/recovery_instructions.md. DESIGN_LOG D7.

- Step 12 (fd49aac): core/validation + speech prep + server gate; tests replay the real failures.
- Step 11 part (166d5d1): translate stage, vLLM adapter, lifecycle + gaming policy (fake-clock tests).
- Step 11 regress (GPU, 2026-12-11 ~00:10): `bench.regress run --config new_path`, 3 seeds x 10 chapters:
  errors 0, est. dropped 0, samples with CJK 0, loops 0, para mismatch 3 (all one no-Chinese separator
  line passed through, x1.0 -> effectively 0), final short 0, ratio mean 3.43. Seeds took 14.8/12.3/12.6 s
  for 28,662 source chars (~2,200 chars/s; production ~41). vLLM load 65 s. Report:
  bench/results/regress/compare_new_path.md. NOT YET LOGGED in PERF_LOG (needs figure).

- Steps 11+13 worker (a92c841): long-poll worker, Kokoro render + alignment, gaming control endpoints/CLI.
  Step 13 GPU check: 151 sentences, 828 s audio in 15.7 s (53x real time), alignment monotone and
  covering (bench/results/phase2a/render_check.json).
- Gaming mode real test (GPU, ~00:16-00:23): paused 5.3 s after a 7 GB CUDA load, vLLM asleep +
  Kokoro unloaded 43 s later (in-flight work finished), no progress while paused, resumed 48 s after
  the load stopped (45 s hold), vLLM awake in 1.1 s, work continued. Timeline:
  bench/results/phase2a/gaming_test_timeline.json. It exposed 2 validate false positives (fixed, 5e0c581).
- Steps 9+10 (5e0c581, 27bea37): site adapters, acquire pool; 4 sites match the old scraper on recorded
  pages; dxmwx 520 (site down) -> old scraper kept for it; live acquire of 766e02c8 ch 6-10 identical.

Next:
1. Dress rehearsal: 15 recovered chapters of e03116b8 + 5 acquired live for 766e02c8 (bench/rehearsal/dress.py),
   then the old PWA served by the new server lists and plays them (Playwright check)
2. Logs: PERF_LOG (new-path regress + figure, render, gaming), DESIGN_LOG D8 (phase 2a build), README layout
3. Relaunch CALVIN; report at top of this file + chat; delete cron 5d68b0a1

Notes / minor decisions:
- D: only /api is refused without a login; the PWA's static files and /internal (the worker is a
  machine, may not carry a user header) are exempt.
- Bug numbering: phase 0's list ends at 16, so the restart/Dismiss loss is bug 17.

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

**Commits on `restructure/phase-1`:** `c122493` progress file · `c8aa019` step 1 ·
`e118e7b` step 2 · `aa3f877` step 3 · `040b82f` step 4 · `e4bdedb` step 5 · `2a018d0` step 7 ·
`0db2cec` step 6 · `4efc176` step 8 · final commit with the logs, figure and this report.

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
- **Commits on `restructure/phase-0`:** `a265d7a` CLAUDE.md · `8b15fee` setup ·
  `352638c` characterization tests · `8fc8746` regression runner · `26547d3` corpus
  baseline + proposal draft · `d19b6a1` logs · final commit with results. Nothing pushed;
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
