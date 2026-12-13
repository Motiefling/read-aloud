# Phase 2b part 1: run checkpoint

Unattended run. Each step is committed when done. A resumed session: read this, `git log`, continue
with the first step not marked done. Branch `restructure/phase-2b`. Work data: `dev-data/work/` (gitignored).

| # | Step | State | Notes |
|---|---|---|---|
| 0 | setup: branch, commit phase-2a leftovers | done | |
| 1 | render loops setting + measurement | done | default 2 threads; cpu_threads 1; processes 1.8x (open question) |
| 2 | URL backfill for recovered chapters | done (3701ee3) | 1,251/1,251 filled; no ch 2393 (2392 is the finale) |
| 3 | fix drag-to-reorder | done (f11c16b) | browser check passes with the CDN blocked |
| 4 | /api/v2 skeleton | done (f2fa9c6) | |
| 5 | production config safety | done (a33cb6a) | |
| 6 | CUTOVER.md | done (7b90ac5) | local fill-ins in CUTOVER.local.md (ignored) |
| 6b | catalog + visibility (addendum) | done (775bc35, 25a911e) | migration 0008, /api/v2/catalog, D12, CLAUDE.md |
| 7 | scan + push branch | done: BLOCKED | 18 hits in 7 old commits; fix proposed in history_rewrite.local.md |
| 8 | report, relaunch CALVIN, delete wake-ups | done | report at the top of RESTRUCTURE_PROGRESS.md |

## Part 1b (follow-ups, history cleanup, push)

| # | Step | State | Notes |
|---|---|---|---|
| 1 | worker token on /internal | done (fe26f62) | |
| 2 | re-add a removed work on play | done (deee5be) | |
| 3 | 0008 catalog owner setting + report | done (f35032f) | |
| 4 | unit file RequiresMountsFor=/data | done (0ea5af6) | |
| 5 | deferred items in DESIGN_LOG | done | |
| 6 | history rewrite (filter-repo) | todo | backups first; verify trees, scan, tests |
| 7 | push restructure/phase-2b; ask about perf/engine-bench | todo | |
| 8 | report | todo | |
