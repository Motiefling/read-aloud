# Phase 2b part 1: run checkpoint

Unattended run. Each step is committed when done. A resumed session: read this, `git log`, continue
with the first step not marked done. Branch `restructure/phase-2b`. Work data: `dev-data/work/` (gitignored).

| # | Step | State | Notes |
|---|---|---|---|
| 0 | setup: branch, commit phase-2a leftovers | done | |
| 1 | render loops setting + 1/2/3 measurement | round 1 done (default torch threads); round 2 running (tts.cpu_threads=1, procs) | results: bench/results/phase2b/render_loops.json, kokoro_threads.json; then PERF_LOG + figure, pick default |
| 2 | URL backfill for recovered chapters | done (3701ee3) | 1,251/1,251 filled; no ch 2393 (2392 is the finale) |
| 3 | fix drag-to-reorder | file fixed (uncommitted until browser test) | 2 bytes differ from official 1.15.6 |
| 4 | /api/v2 skeleton | done (f2fa9c6) | |
| 5 | production config safety | done (a33cb6a) | |
| 6 | CUTOVER.md | done (7b90ac5) | local fill-ins in CUTOVER.local.md (ignored) |
| 6b | catalog + visibility (addendum) | done (775bc35, 25a911e) | migration 0008, /api/v2/catalog, D12, CLAUDE.md |
| 7 | scan + push branch | todo | early scan: hostname + home paths in unpushed history -> likely blocked |
| 8 | report, relaunch CALVIN, delete wake-ups | todo | |
