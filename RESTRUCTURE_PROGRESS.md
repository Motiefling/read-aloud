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

## Next

1. API characterization tests (`tests/characterization/`).
2. Translation regression runner (`bench/regress.py`) + GPU runs.
3. Extraction corpus baseline.
4. Phase 1 proposal (`docs/restructure/PHASE1_PROPOSAL.md`).
5. Logs (`DESIGN_LOG.md`, `PERF_LOG.md`).

## Decisions and notes

## Current-behavior bugs found (not fixed)

## Outputs
