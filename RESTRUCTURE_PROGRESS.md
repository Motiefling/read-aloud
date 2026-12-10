# Restructure phase 0: progress

Branch: `restructure/phase-0` (from `perf/engine-bench`). Nothing pushed, nothing merged.

## Morning report

_Filled in at the end of the run._

## Run setup

- **Wake-ups:** a session-only cron job (`c531ec0f`, hourly at :17) re-prompts this session
  to continue from this file. It lives only as long as this Claude session; if the session
  ends (usage limit, closed window), resume by hand: open the session and say "continue the
  run from RESTRUCTURE_PROGRESS.md". Removed when the run is done.
- **GPU:** Port is playing a game (~6.5 GB VRAM). Per her instruction GPU runs go ahead
  anyway, vLLM capped at `--gpu-memory-utilization 0.6`. Speed numbers from tonight are
  not comparable with earlier benchmarks; leakage and coverage are.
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
- 1. API characterization tests: `tests/characterization/` (README there). 58 tests,
  45 golden snapshots, covering all 54 HTTP routes plus the websocket (enforced by
  `test_zz_route_coverage.py`). Passed 4 runs in a row with identical snapshots.
  Real-data smoke test: `python -m tests.characterization.smoke_real_data`; report in
  `bench/results/phase0/smoke_real_data.md` (gitignored). Full suite: 106 passed, 1
  failed (`tests/test_tts.py::TestGenerateChapterAudio::test_generates_and_converts`,
  fails the same way without the new tests: its mocked converter never writes the WAV
  that the code then deletes).

- 2 (code). Regression runner: `python -m bench.regress run|compare|list` (package
  `bench/regress/`), committed. Self-tested on run 2's outputs (reproduces run 2's
  37 vs 0 leftover CJK for AWQ without/with the block).
- 3. Corpus baseline: `bench/results/corpus_baseline/SUMMARY.md` + raw output (gitignored).
  24 PDFs + 6 e-books; mean PDF coverage 85.1%; one flagged (Fleischmann2011, no text
  layer, OCR recovers 4,311 words). Tesseract present; OCR check OK.

## In progress

- 2 (GPU runs). `bench/results/regress/chain.sh` runs hf_waterlock → hf_bf16_prod →
  vllm_awq_pen_block, 3 seeds each, logging to `chain.log`; each run writes
  `bench/results/regress/<config>/{raw,meta}.json`. The chain skips configs that already
  have `meta.json`, so re-running it resumes. A partly finished run (raw.json but no
  meta.json) restarts from scratch. Started 11:41.
- 4. Phase 1 proposal drafted: `docs/restructure/PHASE1_PROPOSAL.md`; section 9.1 and
  open question 10 wait for the regression results.

## Next

2. When the chain finishes: `python -m bench.regress compare hf_bf16_prod hf_waterlock
   vllm_awq_pen_block --out perf_regress_baseline.md`, then write the answers to the two
   waterlock questions at the top of `perf_regress_baseline.md`; confirm VRAM freed.
4. Fill proposal section 9.1 + open question 10 from those results.
5. Logs (`DESIGN_LOG.md`, `PERF_LOG.md`, `docs/figures/make_figures.py`).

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
