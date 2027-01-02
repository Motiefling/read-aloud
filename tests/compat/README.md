# Compatibility-layer tests (phase 1, step 6)

The phase 0 characterization tests, run **unchanged** against the new app
(`readaloud/apps/server/compat_app.py`): today's `/api` and `/internal` routes reimplemented on
the new repository. Each `test_*.py` here imports the phase 0 test functions; `conftest.py`
gives them an `env` with the same interface.

```
python -m pytest tests/compat                         # check
COMPAT_REGEN=test_a,test_b python -m pytest tests/compat   # rewrite the named overrides only
python -m tests.compat.smoke_real_data --out bench/results/phase1/compat_smoke_real_data.md
```

## How a new-schema app is compared with old-schema snapshots

1. The same fixture is seeded in the **old** schema, then migrated by the real import
   (migrations 0000-0002). `''` and `local` are kept as their own users here, so anonymous
   calls see what they saw before (production folds both into the main listener, decision 7;
   `tests/unit/persistence` covers that).
2. "DB changes" are diffed on the **legacy export**: the new tables rebuilt in the old shape
   (`legacy_view.write_legacy_db`), then diffed exactly as phase 0 diffed the old tables.
3. Setup SQL the phase 0 tests run against old tables (`env.query`) goes through a round trip:
   export to an old-shape file, run the SQL there, re-import before the next request.

## Snapshots that differ from phase 0 on purpose (`snapshots/`)

A file in `snapshots/` overrides the phase 0 golden of the same name; every other test must
match its phase 0 golden byte for byte. The phase 0 goldens are untouched (the old app still
passes them). Each override differs from its golden **only** in the fields listed.

| Snapshot | Fix | What changed |
|---|---|---|
| `test_cancel_job` | (a) cancel keeps chapters | the 17 scraped/error chapters of novel-long are no longer deleted |
| `test_remove_from_queue` | (a) remove keeps chapters | same 17 chapters kept; the follow-up chapter list shows them (13 `scraped`, 4 `error`) |
| `test_startup_rewrites_state` | (b) status derived | novel-long (still queued) reads `pending` after startup, not `completed` |
| `test_retry_chapter`, `test_reprocess_tts`, `test_chapter_error_and_reset`, `test_add_to_queue`, `test_add_chapters`, `test_retry_scrape_job` | (b) | novel-short is put back in the queue, so it reads `pending`, not `completed` |
| `test_retry_processing_job`, `test_pause_resume` | (b) | novel-long is queued but no longer being worked on (re-queued / paused), so it reads `pending`, not `processing` |
| `test_reorder_queue` | (c) unique positions | after the partial reorder `[novel-long]`, novel-paused moves to position 2 instead of sharing position 1 |
| `test_listened` | bug 12 (Port's decision) | the mark for chapter 999 of a 45-chapter novel isn't stored |
| `test_migrate_local_state` | bug 12 | marks for chapter 50 (doesn't exist) aren't stored |
| `test_save_playback` | bug 12 | playback for an unknown novel isn't stored (still 200) |
| `test_create_notes` | bug 12 | a note on chapter 500 of a 5-chapter novel returns 404 "Chapter not found" |
| `test_create_rules` | bug 12 | a rule scoped to an unknown novel returns 404 "Novel not found" |
| `test_select_voice` | bug 7, D34 | the chosen voice is kept in the database, per person (D36); `config.yaml` and the old settings object stay as they were |
| `test_voices_list`, `test_select_voice` | D57 | the grades are those Kokoro's makers give, Eric, Liam and Santa are in the list, and each group goes from best to worst grade |
| `test_voices_list`, `test_select_voice` | D58 | the 26 voices of other languages are in the list, and each voice has a `language` and a `full_name` |
| `test_voice_preview` | D20 | the server doesn't synthesize previews; without a pre-made clip the route returns 404 with how to make it |
| `test_replacement_lists`, `test_worker_replacements` | D53 | the glossary's two entries for every book are in the rule lists (and change the rule-set hash) |
| `test_chapter_lists`, `test_chapter_detail_each_status`, `test_remove_from_queue` | D53 | translated chapters read `translation_stale: true`, as after any new translation rule |
