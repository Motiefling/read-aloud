# Phase 2b part 1: run checkpoint

Unattended run. Each step is committed when done. A resumed session: read this, `git log`, continue
with the first step not marked done. Branch `restructure/phase-2b`. Work data: `dev-data/work/` (gitignored).

| # | Step | State | Notes |
|---|---|---|---|
| 0 | setup: branch, commit phase-2a leftovers | done | |
| 1 | render loops setting + measurement | done | default 2 threads; cpu_threads 1; processes 1.8x (open question) |
| 2 | URL backfill for recovered chapters | done (056d05b) | 1,251/1,251 filled; no ch 2393 (2392 is the finale) |
| 3 | fix drag-to-reorder | done (097d90e) | browser check passes with the CDN blocked |
| 4 | /api/v2 skeleton | done (a305bab) | |
| 5 | production config safety | done (d04dd16) | |
| 6 | CUTOVER.md | done (7370dec) | local fill-ins in CUTOVER.local.md (ignored) |
| 6b | catalog + visibility (addendum) | done (245b06a, 9174a45) | migration 0008, /api/v2/catalog, D12, CLAUDE.md |
| 7 | scan + push branch | done: BLOCKED | 18 hits in 7 old commits; fix proposed in history_rewrite.local.md |
| 8 | report, relaunch CALVIN, delete wake-ups | done | report at the top of RESTRUCTURE_PROGRESS.md |

## Part 1b (follow-ups, history cleanup, push)

| # | Step | State | Notes |
|---|---|---|---|
| 1 | worker token on /internal | done (735c195) | |
| 2 | re-add a removed work on play | done (312fbaa) | |
| 3 | 0008 catalog owner setting + report | done (78b7f5f) | |
| 4 | unit file RequiresMountsFor=/data | done (6daffe3) | |
| 5 | deferred items in DESIGN_LOG | done | |
| 6 | history rewrite (filter-repo) | done | backups kept; phase-2b tree identical; scan 0 hits; hashes in docs remapped |
| 7 | push restructure/phase-2b; ask about perf/engine-bench | done; perf/engine-bench deleted from origin (Port: yes) | |
| 8 | report | done | |

## Part 2 (alias dedup, flaky tests, final dry run)

| # | Step | State | Notes |
|---|---|---|---|
| 1 | alias domains -> canonical identity (D16) + migration merge | done (2bde629) | |
| 2 | deterministic gaming-mode tests; full suite x5 | done (52aaa3f) | 5/5 x 392 passed, CALVIN up |
| 3 | final dry run on N:\Read-Aloud\audiobooks-2026-12-12.db.bak (copy only) | running | python -m bench.final.dry_run run ...; results dev-data/final/ |
| 4 | CUTOVER.md: duration + expected counts | todo | |
| 5 | scan + push | todo | |
| 6 | report | todo | |
