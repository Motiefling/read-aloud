# Migration dry run: importing the old data into the new schema

**Source:** two fresh copies of `dev-data/audiobooks.db` (the production backup); MP3s checked by listing `N:\Read-Aloud\novels - Dev Copy` (read only). **Migrations:** 0000_legacy_rename, 0001_initial, 0002_import_legacy. **Run at (recorded `now`):** fixed per run for reproducibility.

## Headline

- **Invariants:** 11 of 11 pass.
- **Merges:** 3 duplicate pairs merged into one work each.
- **Orphans dropped:** 3,203 chapter rows of 3 deleted novels; 2 listened marks pointing at missing chapters.
- **Novel status is derived now:** 42 novels read differently (all queued or paused novels that were stored as `completed` or `failed`).
- **Run twice on fresh copies:** reports identical; database digests identical (every table, row by row).

## Counts before and after

| Old table | Rows |
|---|---:|
| novels | 125 |
| chapters | 135,701 |
| jobs | 945 |
| playback_state | 118 |
| novel_tags | 129 |
| notes | 2 |
| user_settings | 6 |
| listened_chapters | 14,708 |
| pre_translation_replacements | 1 |
| post_translation_replacements | 12 |
| term_dictionaries | 0 |

| New table | Rows |
|---|---:|
| works | 122 |
| work_sources | 122 |
| sections | 129,619 |
| stage_records | 425,924 |
| voice_presets | 1 |
| renders | 55,467 |
| replacement_rules | 13 |
| users | 1 |
| library_entries | 122 |
| entry_tags | 126 |
| listened_sections | 14,681 |
| progress | 116 |
| notes | 2 |
| user_settings | 6 |
| queue_order | 44 |
| jobs | 74,152 |
| compat_work_state | 122 |
| compat_jobs | 945 |
| compat_settings | 1 |

## Status mapping applied

Chapter statuses of the sections created (after merges; orphans excluded):

| Old status | Sections | New state |
|---|---:|---|
| audio_ready | 55,467 | + translate, speech_prep done; validate skipped (legacy); render with alignment none |
| error | 284 | acquire + normalize done; translate failed; translate job failed (attempts 1) |
| scraped | 73,867 | acquire + normalize done; translate job pending if the work is queued |
| translated | 1 | + translate done (unaligned); render job pending if queued |

| Jobs created | Count |
|---|---:|
| render pending | 1 |
| translate failed | 284 |
| translate pending | 73,867 |

Novel status (`completed` / `pending` / ...) is no longer stored; it is derived (`core/legacy/status.py`). Where the derived value differs from the stored one:

| Stored -> derived | Novels |
|---|---:|
| completed -> pending (queue: paused) | 39 |
| failed -> pending (queue: queued) | 1 |
| completed -> pending (queue: queued) | 2 |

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

- Users after import: 1. The owner is the user with the most rows (the main listener) (14,834 rows); rows from (empty id), local would merge into the owner: none in this data.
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
| `completed` novels still queued (not paused) | 2 | status derived now: `pending` |
| Audio on the shared drive | 55,667 MP3s, 8,327.9 h, 261.2 GB | not copied: renders point at existing files |
| term_dictionaries rows | 0 | not imported (table left as legacy_term_dictionaries) |

## Invariant checks

All automated; the migration rolls back if any fails.

| Check | Result | Numbers |
|---|---|---|
| Every old chapter of a live novel maps to exactly one section | pass | chapters 132,498, sections 129,619 |
| Every section, read back in the old shape, equals its chapter row (all 13 columns) | pass | compared 129,619, differences 0 |
| No listened mark lost except listed orphans (merge duplicates combined) | pass | old 14,708, new 14,681, orphans_dropped 2, merged_duplicates 25 |
| Every playback row survives (merged pairs: latest wins) | pass | old 118, new 116, orphans_dropped 0 |
| Every audio_ready section has a render whose MP3 exists | pass | audio_ready_sections 55,467, render_without_file_key 0, mp3_check listed N:\Read-Aloud\novels - Dev Copy, mp3_checked 55,467, mp3_missing 0 |
| Library entries only for users who had state; owner has one per work | pass | users_with_entries 1, users_with_old_state 1, owner_entries 122, works 122, non_owner_entries 0 |
| Every work, read back in the old shape, equals its novel row (status derived) | pass | compared 122, merged_away 3 |
| User settings preserved | pass | old 6, new 6 |
| Notes preserved | pass | old 2, new 2 |
| Replacement rules preserved | pass | old 13, new 13 |
| Old whole-novel jobs preserved (for /api/jobs) | pass | old 945, new 945 |

