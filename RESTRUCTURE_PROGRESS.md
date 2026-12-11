# Restructure phase 1 (steps 1-8): progress

Branch: `restructure/phase-1` (from `restructure/phase-0`). Nothing pushed, nothing merged.
Handoff: build steps 1-8 of `docs/restructure/PHASE1_PROPOSAL.md` section 10, then stop.
Wake-ups: session cron job (hourly at :13) re-prompts from the "Next" list; delete when done.

## Next
1. Step 1: `readaloud/base` (models, ids, clock, config split) + unit tests.
2. Step 2: `readaloud/contracts/v1` + round-trip tests.
3. Step 3: migration framework + `0001_initial.sql`.
4. Step 4: import migration + dry-run report (`docs/restructure/migration_dry_run.md`).
5. Step 5: SQLite repository adapter.
6. Step 7: storage adapter (before step 6: the compat layer needs it).
7. Step 6: compatibility layer, router by router, against the phase 0 snapshots.
8. Step 8: queue core + `/internal/v1`.
9. Report (top of this file and in chat), logs, README layout.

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
