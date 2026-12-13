# Final migration dry run on the production backup (2026-12-12)

Phase 2b part 2: every numbered migration (0000-0008) on two fresh copies of the production backup made on 2026-12-12, run with `python -m bench.final.dry_run run` and written by `python -m bench.final.dry_run doc` from the saved results. Nothing in production was touched: the backup was copied, and the production `novels` folder was only listed.

## Summary

- **Duration of the full migration (0000–0008):** 50 s with the chapter lists fetched live (as on cutover evening), 23 s from the list cache. Plan for about a minute, plus a minute for the dry run before it.
- **Two runs on fresh copies:** reports identical; database digests identical (33 tables, row by row).
- **Invariants:** 11 of 11 pass (details at the end), including all 56,026 MP3s found on the share.
- **Chapter recovery (0004):** 1,251 chapters re-attached; **URL backfill (0006):** 1,251 of 1,251 filled, 0 unmatched.
- **Alias domains (D16):** 0 works merged into a canonical twin; 0 alias-domain works without one.
- **Catalog owner (0008):** the given login (the catalog owner, Alan), applied to 122 of 122 works.
- **Read requests on the migrated copy:** 2,335 requests over 122 works, **0 server errors**.

## Checks after migrating

| Check | Result | Numbers |
|---|---|---|
| Catalog owner printed by the migration is the given login | pass | given (catalog_owner); applied to 122 of 122 |
| Every work added by the catalog owner | pass | 122 works |
| Users: only the catalog owner; nobody else has a library (Port's is empty) | pass | users 1; entries: catalog owner 122, others 0 |
| The 1,249 recovered chapters of e03116b8 present, with web addresses | pass | sections 1144–2392: 1,249, without URL 0 |
| No section anywhere without a web address | pass | 0 |
| "Check for updates" for e03116b8: no new chapters | pass | last chapter 2392 (has URL: True); 1 page fetched; state done, new chapters 0 |
| Compat and /api/v2 reads on the migrated copy: no server errors | pass | 2,335 requests in 16 s |

## Counts after every migration

The import's own tables are in the next section; these are the final row counts once 0004–0008 have run too (0004 adds the recovered sections).

| Table | Rows |
|---|---:|
| works | 122 |
| work_sources | 122 |
| sections | 130,870 |
| stage_records | 430,104 |
| renders | 56,026 |
| users | 1 |
| library_entries | 122 |
| listened_sections | 14,770 |
| progress | 116 |
| notes | 4 |
| queue_order | 44 |
| jobs | 74,842 |
| acquire_requests | 0 |

## Differences from the Dec 7 dev dry run

Dec 7 ran 0000–0002 on the Dec 7 backup (`migration_dry_run.md`); this run adds 0003–0008 and uses the Dec 12 backup. Old tables:

| Old table | Dec 7 | Dec 12 | Change |
|---|---:|---:|---|
| novels | 125 | 125 | = |
| chapters | 135,701 | 135,701 | = |
| jobs | 945 | 946 | +1 |
| playback_state | 118 | 118 | = |
| novel_tags | 129 | 129 | = |
| notes | 2 | 4 | +2 |
| user_settings | 6 | 6 | = |
| listened_chapters | 14,708 | 14,797 | +89 |
| pre_translation_replacements | 1 | 1 | = |
| post_translation_replacements | 12 | 12 | = |
| term_dictionaries | 0 | 0 | = |

New tables after the import (0002):

| New table | Dec 7 | Dec 12 | Change |
|---|---:|---:|---|
| works | 122 | 122 | = |
| work_sources | 122 | 122 | = |
| sections | 129,619 | 129,619 | = |
| stage_records | 425,924 | 427,602 | +1,678 |
| voice_presets | 1 | 1 | = |
| renders | 55,467 | 56,026 | +559 |
| replacement_rules | 13 | 13 | = |
| users | 1 | 1 | = |
| library_entries | 122 | 122 | = |
| entry_tags | 126 | 126 | = |
| listened_sections | 14,681 | 14,770 | +89 |
| progress | 116 | 116 | = |
| notes | 2 | 4 | +2 |
| user_settings | 6 | 6 | = |
| queue_order | 44 | 44 | = |
| jobs | 74,152 | 73,593 | -559 |
| compat_work_state | 122 | 122 | = |
| compat_jobs | 945 | 946 | +1 |
| compat_settings | 1 | 1 | = |

| Chapter status | Dec 7 | Dec 12 | Change |
|---|---:|---:|---|
| audio_ready | 55,467 | 56,026 | +559 |
| error | 284 | 285 | +1 |
| scraped | 73,867 | 73,307 | -560 |
| translated | 1 | 1 | = |

What explains them:

- **559 chapters narrated since Dec 7** (audio_ready 55,467 → 56,026; renders +559; pending translate jobs −559). Stage records +1,678: three per newly narrated chapter (translate, speech prep, validate) plus one for a chapter that went to error.
- **Errors:** 284 → 285 (one more chapter failed translation in the old app).
- **Listening since:** listened marks +89 (old) and +89 (new); the same 2 orphan marks and 25 merged duplicates as on Dec 7. Playback rows unchanged (118 → 116 after merges).
- **Notes:** +2; old whole-novel jobs: +1.
- **Novel status now derived:** 42 → 41 novels read differently (one fewer `completed` novel still queued).
- **No new chapters scraped** (chapter rows unchanged), **same merges** (3 pairs) and **same orphans** (3,203 chapter rows of 3 deleted novels; 2 listened marks).
- **New since Dec 7's run:** chapter recovery (1,251), URL backfill (1,251), alias dedup (0 merges), library entry removal (0007, no data change) and visibility (0008).

## Chapter recovery (0004)

Folder listed: the production `novels` folder (list only). 1,251 chapters re-attached; 7 empty chapter files skipped; folders skipped: merged or removed work 3, no such novel 3.

| Work | Recovered | Numbers | Queued |
|---|---:|---|---|
| ba2fd56a | 1 | 5 | no |
| e03116b8 | 1,249 | 1144-2392 | yes |
| e71cf45b | 1 | 487 | no |

## Chapter web addresses (0006)

| Work | Missing | Filled | Unmatched | List entries | Known chapters lined up | Offset |
|---|---:|---:|---:|---:|---:|---|
| ba2fd56a | 1 | 1 | 0 | 794 | 19 | -1 |
| e03116b8 | 1,249 | 1,249 | 0 | 2,393 | 1,135 | 0 |
| e71cf45b | 1 | 1 | 0 | 569 | 566 | -1 |

## Alias domains (D16)

Aliases from config: `cn.ttkan.co` → `ttkan.co`, `fun8.us` → `funs.me`, `tw.ttkan.co` → `ttkan.co`, `wa01.com` → `ttkan.co`.

Works merged into their canonical twin: 0. Alias-domain works with no canonical twin: 0. (No existing work was added through an alias domain; the three merges below are the same-domain pairs of Dec 7.)

## Read requests on the migrated copy

Every compat read route for every work (as three identities: anonymous, the catalog owner, another user) and the /api/v2 reads, through the new server in-process. Audio and covers are served from the local dev data, so files that exist only on the share answer 404 here; only 5xx answers count as errors.

| Route | Answers |
|---|---|
| compat /api/jobs | 200: 1 |
| compat /api/me | 200: 3 |
| compat /api/notes/search | 200: 3 |
| compat /api/novels | 200: 3 |
| compat /api/novels/{id} | 200: 122 |
| compat /api/novels/{id}/chapters | 200: 122 |
| compat /api/novels/{id}/chapters/1 | 200: 114, 404: 1 |
| compat /api/novels/{id}/chapters/1/audio | 200: 2, 404: 113 |
| compat /api/novels/{id}/chapters/2 | 200: 7 |
| compat /api/novels/{id}/chapters/2/audio | 200: 1, 404: 6 |
| compat /api/novels/{id}/cover | 200: 2, 404: 120 |
| compat /api/novels/{id}/notes | 200: 366 |
| compat /api/novels/{id}/playback | 200: 366 |
| compat /api/novels/{id}/replacements/post | 200: 122 |
| compat /api/novels/{id}/replacements/pre | 200: 122 |
| compat /api/queue | 200: 1 |
| compat /api/settings/voices | 200: 1 |
| compat /internal/novels/{id}/replacements/post | 200: 122 |
| v2 /api/v2 | 200: 1 |
| v2 /api/v2/catalog | 200: 2 |
| v2 /api/v2/library | 200: 2 |
| v2 /api/v2/library/{id}/progress | 200: 122 |
| v2 /api/v2/queue | 200: 1 |
| v2 /api/v2/sections/{id} | 200: 121 |
| v2 /api/v2/sections/{id}/render | 200: 81, 404: 40 |
| v2 /api/v2/works | 200: 1 |
| v2 /api/v2/works/{id} | 200: 122 |
| v2 /api/v2/works/{id}/sections | 200: 122 |

The 404s are expected: audio and covers that exist only on the share (not in the local dev data), the one work with no chapters (its chapter 1), and sections whose latest render doesn't exist yet.

Server errors: **0**. Slowest single request: 224 ms (v2 /api/v2/works/{id}/sections).

---

## The import (0002) in detail

**Source:** two fresh copies of the production backup of 2026-12-12 (`backup-2026-12-12.db`, copied from the shared drive, never opened in place); MP3s and chapter files checked by listing `N:\Read-Aloud\novels` (list only). **Migrations:** 0000_legacy_rename, 0001_initial, 0002_import_legacy, 0003_status_indexes, 0004_recover_orphan_sources, 0005_acquire_requests, 0006_backfill_source_urls, 0007_library_entry_removed, 0008_work_visibility. **Run at (recorded `now`):** fixed per run for reproducibility.

## Headline

- **Invariants:** 11 of 11 pass.
- **Merges:** 3 duplicate pairs merged into one work each.
- **Orphans dropped:** 3,203 chapter rows of 3 deleted novels; 2 listened marks pointing at missing chapters.
- **Novel status is derived now:** 41 novels read differently (all queued or paused novels that were stored as `completed` or `failed`).
- **Run twice on fresh copies:** reports identical; database digests identical (every table, row by row).

## Counts before and after

| Old table | Rows |
|---|---:|
| novels | 125 |
| chapters | 135,701 |
| jobs | 946 |
| playback_state | 118 |
| novel_tags | 129 |
| notes | 4 |
| user_settings | 6 |
| listened_chapters | 14,797 |
| pre_translation_replacements | 1 |
| post_translation_replacements | 12 |
| term_dictionaries | 0 |

| New table | Rows |
|---|---:|
| works | 122 |
| work_sources | 122 |
| sections | 129,619 |
| stage_records | 427,602 |
| voice_presets | 1 |
| renders | 56,026 |
| replacement_rules | 13 |
| users | 1 |
| library_entries | 122 |
| entry_tags | 126 |
| listened_sections | 14,770 |
| progress | 116 |
| notes | 4 |
| user_settings | 6 |
| queue_order | 44 |
| jobs | 73,593 |
| compat_work_state | 122 |
| compat_jobs | 946 |
| compat_settings | 1 |

## Status mapping applied

Chapter statuses of the sections created (after merges; orphans excluded):

| Old status | Sections | New state |
|---|---:|---|
| audio_ready | 56,026 | + translate, speech_prep done; validate skipped (legacy); render with alignment none |
| error | 285 | acquire + normalize done; translate failed; translate job failed (attempts 1) |
| scraped | 73,307 | acquire + normalize done; translate job pending if the work is queued |
| translated | 1 | + translate done (unaligned); render job pending if queued |

| Jobs created | Count |
|---|---:|
| render pending | 1 |
| translate failed | 285 |
| translate pending | 73,307 |

Novel status (`completed` / `pending` / ...) is no longer stored; it is derived (`core/legacy/status.py`). Where the derived value differs from the stored one:

| Stored -> derived | Novels |
|---|---:|
| completed -> pending (queue: paused) | 39 |
| failed -> pending (queue: queued) | 1 |
| completed -> pending (queue: queued) | 1 |

## Merges (decision 3)

Rule: the copy with more audio_ready chapters becomes the work; loser chapters map to the winner's by chapter URL, else chapter number, else become new sections; listened marks are combined; the latest progress wins; loser audio fills sections the winner lacks.

| Source | Winner | Loser | Audio ready (W / L) | By URL | By number | Added | Audio filled | Counters (total, processed) |
|---|---|---|---|---:|---:|---:|---:|---|
| funs.me/book/2462.html | 56b9b346 | e4d0ae5d | 616 / 50 | 617 | 0 | 0 | 0 | - |
| funs.me/book/1333.html | f6223218 | 1d2b278c | 237 / 100 | 0 | 99 | 1 | 0 | 299→300, 237→238 |
| funs.me/book/1978.html | e8d02d1f | 1208e4c0 | 200 / 51 | 2163 | 0 | 0 | 0 | - |

Loser MP3s now used by the merged work: 1. Loser MP3s duplicating audio the winner already has, left on disk untouched and unreferenced: 200.

Queue entries of merged-away copies dropped: 2 (1208e4c0 → e8d02d1f (paused), e4d0ae5d → 56b9b346 (paused)). Progress conflicts resolved (latest wins): 2. Listened marks present in both copies (combined): 25. Old whole-novel jobs moved to the merged work: 21. Queue positions renumbered: no (already unique).

## Users and libraries (decision 7)

- Users after import: 1. The owner is the user with the most rows (the main listener) (14,925 rows); rows from (empty id), local would merge into the owner: none in this data.
- Library entries: owner 122 (one per work), everyone else 0.

## Orphans (dropped or detached, listed)

| What | Count | Detail |
|---|---:|---|
| Chapter rows whose novel no longer exists | 3,203 | 1d602750: 2,359, 73574fef: 10, 766f2edf: 834 |
| Listened marks pointing at a missing chapter | 2 | 6860c224 ch 102, c6a31916 ch 213 |
| Playback rows pointing at a missing chapter or novel | 0 |  |
| Tags of missing novels | 0 |  |
| Notes on a missing novel (dropped) | 0 |  |
| Notes on a missing chapter (kept as book notes) | 0 |  |
| Rules scoped to a missing novel | 0 |  |

## Edge cases (proposal section 6.5), measured

| Case | Count | Handling |
|---|---|---|
| Same source URL added twice | 3 URLs → 6 novels | merged (above) |
| Chapter rows whose URL also appears in another novel | 5,560 | all in the merged pairs |
| Novels with no chapters | 1 | work with no sections |
| Gaps in chapter numbers | 206 missing numbers in 15 novels | ordinal is 1..n; number keeps the original |
| First chapter number isn't 1 | 7 | same |
| total_chapters ≠ chapter rows | 3 | kept as stored (compat counters) |
| processed_chapters ≠ audio_ready rows | 6 | kept as stored (compat counters) |
| audio_ready with no rule hash (pre / post) | 2,602 / 2,601 | input hash `legacy:none`: not stale |
| audio_ready with no audio path | 0 | render with no key |
| Paused novels (with unprocessed chapters) | 41 (41) | queue entry paused; jobs exist but aren't leased |
| `completed` novels still queued (not paused) | 1 | status derived now: `pending` |
| Audio on the shared drive | 56,226 MP3s, 8,394.6 h, 263.3 GB | not copied: renders point at existing files |
| term_dictionaries rows | 0 | not imported (table left as legacy_term_dictionaries) |

## Invariant checks

All automated; the migration rolls back if any fails.

| Check | Result | Numbers |
|---|---|---|
| Every old chapter of a live novel maps to exactly one section | pass | chapters 132,498, sections 129,619 |
| Every section, read back in the old shape, equals its chapter row (all 13 columns) | pass | compared 129,619, differences 0 |
| No listened mark lost except listed orphans (merge duplicates combined) | pass | old 14,797, new 14,770, orphans_dropped 2, merged_duplicates 25 |
| Every playback row survives (merged pairs: latest wins) | pass | old 118, new 116, orphans_dropped 0 |
| Every audio_ready section has a render whose MP3 exists | pass | audio_ready_sections 56,026, render_without_file_key 0, mp3_check listed N:\Read-Aloud\novels, mp3_checked 56,026, mp3_missing 0 |
| Library entries only for users who had state; owner has one per work | pass | users_with_entries 1, users_with_old_state 1, owner_entries 122, works 122, non_owner_entries 0 |
| Every work, read back in the old shape, equals its novel row (status derived) | pass | compared 122, merged_away 3 |
| User settings preserved | pass | old 6, new 6 |
| Notes preserved | pass | old 4, new 4 |
| Replacement rules preserved | pass | old 13, new 13 |
| Old whole-novel jobs preserved (for /api/jobs) | pass | old 946, new 946 |

