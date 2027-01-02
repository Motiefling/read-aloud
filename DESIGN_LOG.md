# Design log

Decisions about the app and its architecture: structure, API, data model, UI, users,
deployment, scraping behavior. Speed and translation-quality work goes in
[PERF_LOG.md](PERF_LOG.md). Items are numbered D1, D2, …; resolved items are marked, never
renumbered.

## Current state

- **Architecture:** restructure into ports and adapters, built and waiting for cutover.
  Branches stack `restructure/phase-0` → `phase-1` → `phase-2a` → `phase-2b`
  ([D1](#d1-2026-12-10-restructure-into-ports-and-adapters),
  [D2](#d2-2026-12-10-phase-1-approved-decisions-and-schema-changes),
  [D3](#d3-2026-12-10-importing-the-old-data), [D8](#d8-2026-12-11-phase-2a-the-new-worker-and-the-stages-around-it-steps-913),
  [D10](#d10-2026-12-12-phase-2b-part-1-finishing-before-the-cutover)). New code lives in
  `readaloud/`; `app/` is unchanged and still what runs in production. The cutover checklist is
  `docs/restructure/CUTOVER.md`; the migration dry run on a fresh production backup comes first.
- **API behavior today** is pinned by golden snapshots in `tests/characterization/`
  (58 tests, every route).

## Open items

- **D1:** resolved: Port approved the phase 1 proposal (answers in D2).
- **D3:** the import has only run on copies. Running it for real is part of cutover (step 14).
- **D4:** resolved (decision A, [D6](#d6-2026-12-10-decisions-for-phase-2a-a-f)): status
  stays computed, now in SQL. List 75 ms, queue 106 ms (old 41 / 55), PERF_LOG P8.

- **D7:** resolved ([D10](#d10-2026-12-12-phase-2b-part-1-finishing-before-the-cutover)):
  migration 0006 fills in the source URLs from the site's chapter list (1,251 of 1,251 on a dev
  copy). Titles are still empty for recovered chapters; the list has them, if wanted.

- **D8:** gaming mode's "others' VRAM" counts everything that isn't measured as ours (a load's
  CUDA context, Kokoro until its load is measured). Good enough with a GB-sized threshold; a
  per-process reading would need NVML on Linux or a Windows performance counter.
- **D9:** resolved ([D10](#d10-2026-12-12-phase-2b-part-1-finishing-before-the-cutover)): with the URLs filled in, the acquire pool continues; for
  e03116b8 it finds no chapter after 2,392 (the site's finale).
- **D11:** resolved (2026-12-12, phase 2b part 1b; Port: yes). Playing a work or marking a
  chapter listened puts it back on the user's shelf, through the compat routes and /api/v2 alike.
  A hidden entry is unhidden, keeping its listened marks and tags; a missing one is created. It
  lives in the library repository (`save_progress` and `mark_listened` go through `add_entry`),
  so every caller gets it. v2's `PUT /library/{id}/progress` now re-adds instead of answering 404
  (the work must still be visible). Tests: `tests/compat/test_readd_on_play.py`; no snapshot
  changed.
- **D12:** decided ([entry](#d12-2026-12-12-the-catalog-model-a-refinement-of-decision-2-content-vs-library)):
  the catalog model. The compat routes filter by visibility too since uploads exist
  ([D31](#d31-2026-12-31-books-from-files-epub-and-mobi)).
- **D14 (post-cutover; Port, 2026-12-12):** run narration loops as separate processes (1.8×
  for two, against 1.2× for two threads, PERF_LOG P3). Not before the cutover: the cutover ships
  the tested default of 2 threads. When built, **gaming mode must pause every process** and each
  must unload its Kokoro. Options: the worker starts its render loops as subprocesses and
  relays pause/resume to them, or a second worker with `--pools render` and its own `worker_id`
  (works today, but each process runs its own gaming-mode loop and VRAM accounting, and each
  must see the other's Kokoro as "ours", not as another program). Or batch Kokoro per call.
- **D15 (post-cutover):** run the service as a dedicated non-root user (e.g. `read-aloud`,
  owner of `/opt/read-aloud/data`, write access to `/data`, `User=` in the unit file). Listed in
  CUTOVER.md section 9; not part of the cutover.
- **D19:** built ([entry](#d19-2026-12-30-starting-and-stopping-the-worker)). Open: a worker killed from
  Task Manager still leaves vLLM running until it is stopped by hand.
- **D21:** in progress ([entry](#d21-2026-12-30-the-redesigned-frontend-shelf-book-page-and-player)): the redesigned
  frontend in `web/`. Built: shared parts, shelf, book page, player. Not served by the server yet.
- **D22:** in progress ([entry](#d22-2026-12-30-the-new-frontends-catalog-adding-a-book-and-queue)): the new
  frontend's catalog, adding a book by link, and queue.
- **D23:** in progress ([entry](#d23-2026-12-30-the-new-frontend-on-wide-windows)): the new frontend on
  tablets and desktops. Later screens need to fit it too.
- **D24:** in progress ([entry](#d24-2026-12-31-the-new-frontends-settings-notes-word-fixes-and-read-along)): You,
  notes, word fixes and read along. Every screen of the redesign now exists. Open: a pronunciation fix doesn't
  reach a finished chapter through "Narrate again", and what has to happen before `web/` replaces `pwa/`.
- **D25:** built, not switched on ([entry](#d25-2026-12-31-switching-the-server-to-the-new-frontend)): `server.frontend`
  chooses which app the server gives browsers.
- **D20:** built and deployed (2.0.1, 2026-12-30) ([entry](#d20-2026-12-30-voice-previews-are-made-ahead-of-time)). Its open point, British
  voices narrated with American pronunciation, is done in D57.
- **D31:** in progress ([entry](#d31-2026-12-31-books-from-files-epub-and-mobi)): books from files. Built: EPUB and
  MOBI (live since 2026-12-30), PDF ([D32](#d32-2026-12-31-pdf-files)). Scans: [D41](#d41-2026-12-31-reading-scans).
- **D34:** built and deployed (2026-12-30) ([entry](#d34-2026-12-31-choosing-a-voice-works-again)); its one voice for everybody is replaced by D36.
- **D36:** built and deployed (2026-12-31) ([entry](#d36-2026-12-31-a-voice-per-person-and-several-narrations-of-a-book)): a voice per person, and several
  narrations of one book.
- **D42:** built and live (2026-12-31) ([entry](#d42-2026-12-31-a-queue-for-long-novels)): a long novel is queued once and made a stretch at a time. Folding
  away books with nothing to do is live, and so are chapters ahead of each listener (both 2026-12-31; migration 0009, which only adds a table and an index).
- **D43:** built and live (2026-12-31) ([entry](#d43-2026-12-31-paragraphs-the-site-cut-in-two)): paragraphs cut in two by the site are joined before translating. Open: whether to redo the 555 finished
  chapters that have such a cut, and skipping a site notice between two halves.
- **D44:** built, live since 2026-12-31 ([entry](#d44-2026-12-31-tags-in-the-catalog)): filtering by tag and sorting in the catalog.
- **D45:** built, live since 2026-12-31 ([entry](#d45-2026-12-31-the-book-page-on-phones)): the title opens the book's site again, the original title is shown, and there are quick buttons in the bar.
- **D46:** built, live since 2026-12-31 ([entry](#d46-2026-12-31-bookmarks)): links to novels on sites the scraper doesn't know are kept on the shelf as bookmarks, and can be tried again later.
- **D47:** built and live (2026-12-31, late evening) ([entry](#d47-2027-01-01-catalog-tags-and-personal-tags)): catalog tags for everybody beside each person's own (migration 0010).
- **D48:** built and live (2026-12-31, late evening) ([entry](#d48-2027-01-01-tags-a-book-gets-by-itself)): each book gets catalog tags for its kind and its site's genre (migration 0011).
- **D49:** built and live (2027-01-01, afternoon) ([entry](#d49-2027-01-01-starting-a-novel-at-a-chapter-number)): start a novel at a chapter number; the chapters before it are listed as skipped, and can be hidden or fetched later
  (migration 0012). Open: books that were started at a later chapter before this can't get their earlier ones.
- **D50:** built and live (2027-01-01, afternoon) ([entry](#d50-2027-01-01-stop-points-for-authors-notes)): a paragraph that starts with a chosen text ends what is translated of a chapter (migration 0013). Open: which texts to use; none
  are set.
- **D51:** built and live (2027-01-01, 3:19 PM Central) ([entry](#d51-2027-01-01-stories-from-ao3-by-their-link)): stories from AO3 by their link, private until shared. The first real story on the live server waited about three and a half minutes for AO3.
- **D52:** built and live (2027-01-01, afternoon) ([entry](#d52-2027-01-01-the-chapters-number-and-title-read-aloud)): a narration begins with the chapter's number and title (`tts.say_titles`). Open: how to say four-digit numbers; finished chapters get it only when they
  are narrated again.
- **D53:** built and live (2027-01-01, afternoon) ([entry](#d53-2027-01-01-the-glossary)): fixed translations for names and terms, and a list of the words the translator had to guess (migration 0014).
- **D54:** built and live (2027-01-01, 5:02 PM Central) ([entry](#d54-2027-01-01-the-chapter-you-are-on)): the shelf says "Chapter 430 of 500", by the book's own numbers also when it was added from a later chapter.
- **D55:** built and live (2027-01-01, 11:38 PM Central) ([entry](#d55-2027-01-01-chapter-numbers-as-the-titles-say-them)): every chapter is shown with the number its title says.
- **D56:** live since Jan 2, 2027, 1:31 AM Central ([entry](#d56-2027-01-02-taking-out-what-is-no-chapter)): chapters that are only an author's note can be removed, for the person who removes them (migration 0015).
- **D57:** live since Jan 2, 2027 ([entry](#d57-2027-01-02-voices-made-in-the-workbench)): voices made in CALVIN's voice workbench as narrators (migration 0016), British pronunciation for British voices, and Kokoro's own grades.
- **D58:** live since Jan 2, 2027, about 10:35 AM Central ([entry](#d58-2027-01-02-the-voices-of-other-languages)): Kokoro's 26 voices for other languages, and the voice list grouped by language.
- **D59:** live since Jan 2, 2027, 12:47 PM Central ([entry](#d59-2027-01-02-importing-a-voice-in-the-app)): importing a workbench voice in the app, with a sample the worker records by itself.
- **D60:** built, not live ([entry](#d60-2027-01-02-pauses-as-in-the-workbench)): sentences are cut as in the workbench ("Mr. Lin" and "Stop!" she said stay whole), for every new narration, and a pause set to 0 is none. Only the server changes.
- **D16:** decided and built (Port, 2026-12-13; phase 2b part 2): **a work's identity uses the
  canonical domain.** Decision 2 dedups works by canonical source identity, and this extends it
  to site aliases.
  - `core/sources/identity.py` (`source_of`, `canonical_url`) takes an alias map, alias host →
    canonical host. The map is built from config (`ScraperSettings.alias_map()`, the sites'
    `aliases`), so there's no per-domain code.
  - The server uses it when adding a URL, in the compat "Add novel" route and in /api/v2
    `POST /library`. A URL on an alias finds the existing work instead of creating a second
    copy.
  - The migrate CLI passes it to the import (option `site_aliases`). Works added through an
    alias domain that match a canonical work merge with the existing rule: more audio wins,
    chapters map by URL (aliases included) then by number, listened marks combine, latest
    progress wins.
  - The report lists those merges under `alias_domains`, plus alias-domain works with no
    canonical twin, whose identity and `source` become the canonical domain while `added_url`
    keeps the address as added.
  - Domains without aliases are unchanged.
  - If a site's aliases turn out not to share its book ids, remove the alias from config; the
    rule follows. (Port is confirming this with Alan.)
  - Tests: `tests/unit/persistence/test_alias_identity.py`. The real merge count is in
    `docs/restructure/final_dry_run.md`.
- **D13:** resolved (2026-12-12, phase 2b part 1b; Port: yes). With the server bound to
  localhost, the worker reaches `/internal` through `tailscale serve`, so every tailnet device
  could reach it. Now every `/internal/*` request must carry the worker token
  (`internal_api.token`, the same value in the server's and the worker's config), sent as
  `Authorization: Bearer` (`contracts/v1/auth.py`) and checked in constant time; otherwise 401.
  The worker sends it on every call, long-polls included, and so does the gaming command.
  Production refuses to start without a token, with the example's placeholder, or with one
  shorter than 16 characters. Without a token configured (dev, tests), `/internal` stays open.
  Tests: `tests/compat/test_worker_token.py`. Cutover steps 3.2, 3.3 and 3.5.

## Timeline

### D1 (2026-12-10): restructure into ports and adapters

**What and why.** The current code mixes concerns: raw SQL in route handlers, the
translator welded to HF Transformers, a scraper with ~20 `if domain == ...` branches,
Celery and Redis for a queue that the server already owns, and one 3,000-line frontend
file. The performance work (vLLM, batched translation, TTS as its own stage) needs a
pipeline that isn't shaped around one chapter at a time, and the planned directions
(per-user libraries, uploads, read-along, voice presets shared with CALVIN) each need a
seam that doesn't exist yet. So the code is being rebuilt as a core written against ports,
with each technology as a swappable adapter.

**Settled decisions** (from Port, phase 0 handoff):

1. **Document model:** Work → Section → Block → Sentence. The DB holds works, sections and
   per-stage state; block text per stage and alignment live in one JSON file per section
   next to the audio. Block ids like `s0012.b0037`; stale outputs are caught by hashes.
2. **Content vs library:** works are stored once, deduplicated by source identity; library
   entries (user + work) carry tags, progress, listened sections, settings and notes.
   Identity is a port, Tailscale the first adapter. Renders are keyed by voice-preset hash,
   so a voice change re-runs only TTS.
3. **Stages:** acquire → normalize → translate (only when language ≠ target) → speech-prep
   → validate (no CJK, no tone-marked pinyin, every source block covered; failures go back
   to translate) → render. Every output records an input hash and a config hash.
4. **Queue:** jobs per stage per section, priorities from user order (uploads
   first-section-first), leases with timeouts, two worker pools in one process,
   reordering applies to the next lease, pause lets in-flight work finish.
5. **Contract:** versioned message types in `contracts/`; the worker long-polls
   `/internal`; Celery and Redis are removed.
6. **Transition:** current endpoints keep working as a compatibility layer on the new core,
   checked against the phase 0 snapshots; `/api/v2` is built beside them.
7. **Migration:** numbered migrations + schema-version table. Existing tags, progress and
   listened chapters go to Alan's library entries; Port's library starts empty. Notes keep
   their author. Existing MP3s become renders marked "no alignment".

**Phase 0 (done, `restructure/phase-0`):**

- `tests/characterization/`: 58 tests, 45 golden snapshots covering all 54 HTTP routes and
  the websocket as three identities, including write paths and the resulting DB and file
  changes. Deterministic over 4 runs. They record 16 current-behavior bugs, listed in
  `RESTRUCTURE_PROGRESS.md`; the worst: cancelling a job or removing a novel from the queue
  deletes its scraped and error chapter rows, and startup marks a still-queued novel
  `completed` if any chapter has audio.
- Real-data smoke test over three local novels: no route errors; counter drift
  (`total_chapters` / `processed_chapters`) and chapter-number gaps confirmed in real data.
- Translation regression runner and corpus baseline: see [PERF_LOG.md](PERF_LOG.md#2026-12-10-regression-baseline-for-the-restructure-p4-p5).

**Phase 1:** proposed in
[docs/restructure/PHASE1_PROPOSAL.md](docs/restructure/PHASE1_PROPOSAL.md): folder tree,
port interfaces, contracts, draft schema, migration mapping grounded in the real data
(e.g. 3 source URLs that were each added twice, 206 gaps in chapter numbering, 261 GB of
MP3s that must not be copied), the stage/hash model, the queue/lease model, a 15-step
order of implementation, and 10 open questions with recommendations.

**Problems found:** the production database's real schema has a `term_dictionaries` table
and a `novels.dictionary_id` column that `app/database.py` no longer creates (both empty).

### D2 (2026-12-10): phase 1 approved: decisions and schema changes

**Port's answers to the proposal's open questions** (now marked resolved in
[PHASE1_PROPOSAL.md](docs/restructure/PHASE1_PROPOSAL.md#11-open-questions-all-resolved)):

1. New code goes in a fresh `readaloud/` package beside `app/`.
2. Same SQLite file; old tables renamed `legacy_*`, not deleted.
3. The 1333.html pair is the same novel (Alan re-added it after the first copy broke; the
   title was translated differently). All three duplicate pairs merge by one rule: more
   audio_ready wins, listened marks combined, latest progress wins, the loser's audio fills
   chapters the winner lacks.
4. Replacement rules are shared, recording `created_by`; per-user rules stay possible later.
5. Section JSON for migrated chapters is written lazily; the legacy reader serves the old
   `.zh.txt`/`.en.txt` files until then.
6. In phase 1 the worker writes audio straight to the shared drive; the server records the key.
7. Migrated translations are stored unaligned (`alignment: none`).
8. Migrated renders get a `legacy-af_bella` voice preset.
9. Playback speed: both the per-user default and the per-entry speed; the entry wins.
10. Translate sampling: repetition penalty 1.15 plus the CJK token block, keeping Alan's
    numbered chunks and retries (config only for now: `translate_stage` and
    `translation_models` in `config.yaml.example`).
11. (Asked during the build.) Phase 0 bug 12 (user data for chapters and novels that don't
    exist) is **fixed, not reproduced**: the new schema's foreign keys can't hold it, and
    keeping it would mean columns whose only job is to preserve a bug.

**Changes to the proposal made while building** (each marked in the proposal):

- **Migration `0000_legacy_rename` runs before `0001_initial`.** The new schema reuses three
  old table names (`notes`, `user_settings`, `jobs`). Consequence: the old app must never
  start on a migrated database (its `init_db` would recreate empty old tables).
- **Soft delete** (`works.removed_at`, `sections.removed_at`). The old API's delete routes
  keep listened marks and notes (bug 3) and rules (bug 4); with foreign keys those can only
  stay if the section or work row stays. Soft delete keeps them anchored without dangling
  references, and is the better behavior for a shared library anyway.
- **`sections.number`**: the source's chapter number, unique among live sections. The old
  routes address chapters by number; `ordinal` stays the gap-free reading order.
- **`stage_records.output_key`**: where a stage's output lives. For migrated chapters it is
  the old text file (`legacy/novels/<id>/chapter_NNNN.zh.txt`), so the legacy reader can find
  it without guessing (merged sections may live in the other copy's folder).
- **`jobs.render_key` defaults to `''`**, not NULL: SQLite treats NULLs as distinct, so
  `UNIQUE (section_id, stage, render_key)` would not hold for non-render jobs.
- **Transitional `compat_*` tables**, used only by the compatibility layer and dropped at
  cutover: `compat_work_state` (stored `total_chapters`/`processed_chapters`, which the old
  API exposes with their drift, and `queue_status` active/scraping), `compat_jobs` (the
  whole-novel jobs `/api/jobs` lists and the old worker updates) and `compat_settings`
  (which user's entry carries the old shared tags).
- **Old-vocabulary status is derived** (`readaloud/core/legacy/status.py`): chapter status
  from jobs, stage records and renders; novel status from the queue and audio. A queued
  novel is never `completed` (the fix the handoff asked for, bug 5).
- **`translated` chapters get a render job**, not a speech_prep job: the old worker does
  speech prep and TTS together.

### D3 (2026-12-10): importing the old data

**What was built.** `readaloud/adapters/persistence/sqlite/legacy_import/` (read, plan,
write, checks), run as migration `0002_import_legacy` by
`python -m readaloud.apps.cli.migrate`. It plans every new row from the old data first
(pure, no writes), inserts them, then runs 11 invariant checks inside the same transaction
and rolls back if any fails. The strongest check rebuilds the old tables from the new ones
(`legacy_view.export_rows`) and compares them column by column with the old rows.

**Results on the real data** (two fresh copies of the production backup; full report in
[docs/restructure/migration_dry_run.md](docs/restructure/migration_dry_run.md)):

| | Before | After |
|---|---:|---:|
| Novels → works | 125 | 122 (3 merged) |
| Chapter rows → sections | 135,701 | 129,619 |
| Listened marks | 14,708 | 14,681 |
| Playback rows → progress | 118 | 116 |
| Audio_ready chapters → renders | 55,667 | 55,467 |

- **Where the differences go:** 3,203 chapter rows belong to 3 novels that no longer exist
  (dropped, counted); 2,879 chapters of the merged copies map onto their winners' sections;
  2 listened marks point at missing chapters (dropped, listed); 25 listened marks and 2
  progress rows existed in both copies of a merged pair (combined; latest progress wins);
  200 of the losers' MP3s duplicate audio the winners already have (left on disk, unused).
- **Merges:** 1978 and 2462 map chapter for chapter by URL. 1333's copies share no chapter
  URLs, so chapters map by number; the loser fills one chapter the winner was missing
  (its counters go 299→300, 237→238). Two paused queue entries of losers are dropped.
- **All 11 invariants pass.** All 55,467 renders point at an MP3 that exists (checked by
  listing `N:\Read-Aloud\novels - Dev Copy`, read only).
- **Novel status now derived:** 42 novels read differently, all queued or paused ones that
  were stored as `completed` (41) or `failed` (1); they now read `pending`.
- **Deterministic:** two runs on fresh copies gave identical reports and identical
  databases (per-table SHA-256 over every row, `python -m readaloud.apps.cli.db_digest`).
- **Not found in the proposal's survey:** the 3,203 orphan chapter rows; "first chapter
  number isn't 1" is 7 novels among live ones (the proposal's 9 included deleted novels).

### D4 (2026-12-11): the compatibility layer and three data-integrity fixes

**What was built.** `readaloud/apps/server/compat_app.py` and `routes/compat/`: every old
`/api` and `/internal` route reimplemented on the repository (eight routers: novels, chapters,
jobs, queue, me, notes, replacements, internal). The voice-settings routes and the websocket
touch no database, so the old routers are mounted unchanged (bug 7, voice selection rewriting
`config.yaml`, stays with them). Not deployed: production still runs `app/`; background
scraping arrives with the acquire pool (step 9).

**How it is checked** ([tests/compat/README.md](tests/compat/README.md)): the 58 phase 0
characterization tests run unchanged against the new app. The fixture is seeded in the old
schema and migrated by the real import; DB changes are diffed on the legacy export (new tables
rebuilt in the old shape), so they compare directly with the phase 0 snapshots. **41 match
their phase 0 snapshot byte for byte; 17 differ on purpose**, each only in the fields of one
fix. The phase 0 snapshots are untouched (the old app still passes all 58); the regenerated
ones live in `tests/compat/snapshots/`.

**The fixes the handoff asked for** (each regenerated only its own snapshots):

- **(a) Cancelling a job or removing a novel from the queue keeps its chapters.** Before, every
  chapter not `audio_ready`/`translated` was deleted (17 rows in the fixture) and the `.zh.txt`
  files were orphaned; the real data shows the damage: 1,256 such orphan files for one novel.
  Now pending and leased jobs are cancelled and nothing is deleted. The stored counters are
  still set to the translated + audio_ready count, as before. (`test_cancel_job`,
  `test_remove_from_queue`)
- **(b) A queued novel is never `completed`.** Novel status is derived
  (`core/legacy/status.py`): queued → `processing` while a worker is on it, else `pending`;
  not queued → `failed` / `completed` (has audio) / `pending`. Nine snapshots change only in
  that field. (`test_startup_rewrites_state` and the eight listed in the README)
- **(c) A partial reorder can't leave two novels at one position.** The listed novels go
  first in the given order; the others keep their relative order after them;
  `queue_order.position` is UNIQUE. (`test_reorder_queue`)
- **Bug 12** (Port, D2): nothing dangling is stored. Five snapshots.

**Behavior decided while building** (not covered by a snapshot):

- Adding a URL whose canonical identity already exists reuses that work (re-scrapes it)
  instead of creating a duplicate, per settled decision 2. The old API made a second copy;
  that is how the three duplicate pairs came about.
- Renders the old worker reports get the preset `legacy-<current voice>`.

**Real data** (`python -m tests.compat.smoke_real_data`: old app on the backup, new app on its
migrated copy, 54 read calls for the 3 local novels as 3 identities): 46 of 54 responses
identical. The other 8 differ only in derived status (42 novels), the 3 merged-away copies
(absent from lists, their jobs and listened marks moved to the merged work), the 2 orphan
listened marks, and the merged 1333 work's recomputed counters.

**Problem: deriving status is slower.** The old app read a stored `status` column; the new
one derives it from jobs, renders and stage records. After moving large lookups to
one-scan-per-table and pinning join orders: the 6,500-chapter list takes 290 ms (old 40 ms),
`/api/queue` 563 ms (old 62 ms; the PWA polls it every 10 s while the queue view is open),
`/api/me` 103 ms (old 32 ms); medians of 7 calls, figure and method in [PERF_LOG
2026-12-11](PERF_LOG.md#2026-12-11-api-latency-of-the-compatibility-layer-p8). Fine for one household; if it matters, the repository can keep a
derived status per section, updated on every write (open question for Port).

### D5 (2026-12-11): the queue core and /internal/v1

**What was built.** `readaloud/core/queue/`: pure rules (`rules.py`), a `QueueService`
that applies them through a `JobStore` port (`core/ports/queue.py`), lease inputs
(`inputs.py`) and result recording (`results.py`). The SQLite adapter implements the port on
the `jobs` and `queue_order` tables. `/internal/v1` (`apps/server/routes/internal_v1.py`)
serves `contracts/v1`: `POST leases` (long-polls up to 30 s when idle), `heartbeat`,
`results`; an unknown contract version gets 409 with the supported list. No worker uses it
yet; the current worker stays on the old `/internal` until step 11.

**Rules as built** (proposal section 8):

- Priority at lease time, so a reorder or pause applies to the very next lease:
  `priority_hint` (higher first), then queue position, then section ordinal, then stage,
  then oldest job. Paused works get no new leases; their leased jobs still finish.
- **Upload boost:** an uploaded work's first section gets `priority_hint = 1` and jumps the
  queue; its later sections don't start translating until section 1 has audio.
- **Leases:** translate and render 10 min, acquire 5 min (config `queue.lease_seconds`),
  extended by heartbeats. Expired leases are returned on every lease call (no sweeper): back
  to pending with one more attempt, failed after 3. A result for an expired or re-leased
  lease is refused (`Ack accepted=false`, reason `lease expired` / `superseded`).
- **Failures:** `permanent` fails at once; `retryable` and `oom` count as an attempt.
- Lease inputs: translate leases carry the source blocks with the translate-stage rules
  applied (`pre_rules_applied`); for migrated chapters the blocks are built from the old
  `.zh.txt` on the fly (decision 5: section JSON is written the first time a stage stores
  output). Render leases carry sentences (speech-prep rules applied) and the voice preset.
- A translate result becomes the section JSON's aligned translation layer and a translate
  stage record, and queues a render job; a render result becomes a render row
  (`alignment = full` when timings were sent).

**Verified** with a fake clock on two backends, an in-memory store and SQLite (same
scenarios, `tests/unit/core/test_queue_service.py`): order, expiry and the 3-attempt limit,
heartbeats, late results, reorder, pause, the upload boost, failures, separate pools. End to
end through the app on the migrated fixture (`tests/compat/test_internal_v1.py`): translate
lease → result → render lease → result, a late result after expiry, an OOM report, the 409,
and an idle long-poll.

**Deferred:** proposal rule 4 ("render jobs before translate jobs of later sections") is
met for now by the two pools running side by side; if the translate pool races ahead in
practice, a per-work lead limit can be added to `rules.eligible`.

### D6 (2026-12-10): decisions for phase 2a (A–F)

Port's decisions on the phase 1 open questions plus two new ones, recorded with the handoff
for phase 2a (steps 9–13 on `restructure/phase-2a`). Built as noted under each.

- **A. Status speed:** status stays computed (the old app's stored counters drifted, phase
  0 bugs 2 and 5). Made fast instead: one SQL `CASE` (`legacy_view.STATUS_SQL`) mirrors
  `core.legacy.status` and is tested against it for every combination of facts. The chapter
  list is one query. Migration `0003_status_indexes` adds three covering indexes, and the
  store sets a page cache and mmap per connection (config `database:`; mmap must stay off
  if the DB file is on a network drive). The status rules now exist twice, in Python (single
  sections, the facts some write paths need) and in SQL (lists, counts); the equivalence
  test is what keeps them together. Numbers: PERF_LOG 2026-12-10 (P8). *Built.*
- **B. Re-adding a URL:** reuse the existing work and fetch only chapters that don't exist
  yet; never re-scrape existing ones. A second user adding it just gets a library entry,
  with no scraping or GPU work.
- **C. Cleanup:** the 200 duplicate loser MP3s are deleted at cutover, after the rollback
  window. Nothing is deleted in phase 2a.
- **D. No login:** in production config, requests without a `Tailscale-User-Login` header
  are refused with a clear error; the `local` user exists only in dev config.
- **E. vLLM lifecycle:** the worker starts vLLM in WSL when work arrives, health-checks it,
  puts it to sleep after a few idle minutes and shuts it down after a longer idle period
  (both in config). Localhost only.
- **F. Gaming mode:** pause = stop leasing, let in-flight work finish, sleep vLLM, pause
  narration. Triggers: a manual toggle (API endpoint plus a command on Port's PC) and an
  automatic one when other programs' VRAM passes a threshold, resuming after it stays below
  for a set time. Narration on CPU while paused is a setting, off by default.

### D7 (2026-12-10): bug 17, chapters lost after a restart, and their recovery

**Question.** "Strongest Abandoned Young Master" (e03116b8) has rows for chapters 1–1,143,
but `.zh.txt` files for 1–2,392. Alan says the rows vanished when he restarted the home
server while the novel was being processed. Why, and can the new design lose rows that way?

**Cause (bug 17), from the old code and the dev DB's job history.**
1. A restart runs `_mark_stale_jobs_interrupted`: the running "processing" job becomes
   `interrupted`, but the novel goes from `active` back to `queued`, so the worker carries on.
2. The worker's next lease (`GET /internal/work/next`) finds no *running* job and creates a
   new one. The novel now has a stale interrupted job next to a live one.
3. The PWA shows the interrupted job with **Resume** and **Dismiss**. Dismiss calls
   `DELETE /api/jobs/{id}` with no confirmation, the same route as Cancel. That removes the
   novel from the queue and runs `DELETE FROM chapters WHERE status NOT IN ('audio_ready',
   'translated')` (phase 0 bug 1).

The job history fits: eight "Superseded by retry" jobs on Dec 6 (each a restart then a
Resume), then at 23:45:08 a Resume and at 23:45:12 a "Cancelled by user" on the second
interrupted job: two clicks four seconds apart. On Dec 7, chapters 944–1,143 were scraped
again as new rows ("Scraped 200 chapters"); 1,144–2,392 stayed lost. Two other novels lost
one chapter each through the same delete (ba2fd56a ch. 5, after "Removed from queue";
e71cf45b ch. 487).

**Reproduced** in `tests/characterization/test_restart_dismiss.py`: restart → worker lease
→ Dismiss on the old app deletes the fixture novel's 13 scraped and 4 error chapters.

**Why the new design can't.** The same steps on the new app keep all 45 chapters
(`tests/compat/test_restart_dismiss.py`): cancel/dismiss only cancel jobs (fix (a));
startup only releases leases; a chapter delete is a soft delete.
`tests/unit/persistence/test_no_destructive_sql.py` pins that section rows are hard-deleted
in exactly one place, `remove_work` (the explicit "delete novel" route), and that
`remove_work` / `remove_section` are called only from the two delete routes.

**Recovery in the migration** (`0004_recover_orphan_sources`, `legacy_import/recover.py`).
For every live work, a non-empty `chapter_NNNN.zh.txt` whose number has no section becomes
a section with acquire + normalize done (old status `scraped`), no title, no source URL,
and a pending translate job if the work is queued; the work's ordinals are renumbered by
chapter number. A user deleting a chapter in the old app also deleted its text files, so
a file without a row was never deliberately deleted. Folders of merged-away copies and
deleted novels are counted, not recovered. The migration refuses to run without the novels
folder unless told to skip, so it can't be recorded as done without having looked.
On a fresh dev copy, listing `novels - Dev Copy` (read only): **1,251 chapters recovered**,
1,249 of them e03116b8's 1,144–2,392, plus ba2fd56a ch. 5 and e71cf45b ch. 487; 7 empty
files skipped; e03116b8 now lists 2,384 chapters (935 narrated, 1,449 scraped).

**Repair script for the current app** (`scripts/recover_orphan_chapters.py`, stdlib
only): dry run by default, `--apply` to insert `scraped` rows, refuses without an existing
backup copy. On a fresh dev copy it found the same 1,251, a second run found 0, and the old
app's real-data smoke test ran on the repaired copy with no errors. Instructions for Alan:
`docs/restructure/recovery_instructions.md`, including "avoid Dismiss/Cancel until cutover".
Open item D7: recovered chapters have no source URL, so "check for updates" fails on that
novel in the old app ("scrape more chapters" still works).

### D8 (2026-12-11): phase 2a, the new worker and the stages around it (steps 9–13)

**What was built** (branch `restructure/phase-2a`; numbers in PERF_LOG 2026-12-11):

- **Acquire (step 9):** `apps/server/acquire_pool.py` runs in the server process and works
  through `acquire_requests` (migration 0005): one row per work with a remaining count, one
  transaction per chapter, so a crash or restart resumes after the last stored chapter and no
  path deletes anything (bug 17). Each chapter becomes a section with its section JSON (source
  layer, normalized into blocks by `core/stages/normalize.py`) and acquire + normalize records,
  and gets a translate job if its work is queued. Decision B is built here: the add-novel route
  gives a second user a library entry only, and the pool continues past the last chapter's
  "next" link without fetching any known chapter again.
- **Sources (step 10):** `core/ports/source.py` with capabilities (`needs_browser`, `has_toc`,
  `paginated_chapters`, `has_cover`); `adapters/sources/` has a base class, the fetchers (httpx,
  Playwright, a recording wrapper for fixtures) and one module per site holding only that site's
  rules. Selectors stay in config. The old scraper is wrapped (`apps/server/legacy_source.py`) as
  the fallback; dxmwx.org uses it until one of its real pages has been recorded (the site
  answered HTTP 520 when the fixtures were taken).
- **Translate (step 11):** `core/stages/translate/` on a `TranslationEngine` port
  (`core/ports/translation.py`); the vLLM adapter (`adapters/translation/vllm/`: HTTP client,
  the WSL server with sleep mode on localhost, the token-block plugin moved from bench).
- **Validate (step 12):** `core/validation/` (pure checks) and `core/stages/validate.py`, the
  server's gate between translate and render: speech prep (`core/stages/speech_prep.py`: speech
  rules, full-width forms made plain, tone marks stripped from names, sentences) then every
  check; a failure sends the translate job back (failed after `max_attempts`), so nothing reaches
  TTS without passing.
- **Render (step 13):** `core/ports/tts.py`, `adapters/tts/kokoro.py` (sentence by sentence,
  voice mixes), `adapters/audio/assemble.py` (gaps, normalising, MP3), `core/stages/render.py`
  (layout and the alignment file `audio/<work>/<section>/<preset>.align.json`: sentence and
  block spans, monotone, contiguous, ending at the audio's end).
- **The worker:** `python -m readaloud.apps.worker`. `HttpWorkSource` long-polls
  `/internal/v1`; a translate pool (up to 10 sections at once on vLLM), a render pool (one
  section at a time) and a control loop (VRAM readings → gaming mode, server control, heartbeats,
  engine sleep/stop).
- **Decision E:** `core/worker/lifecycle.py` (start when work arrives, sleep after
  `sleep_after_idle_s`, stop after `stop_after_idle_s`, sleep at once when paused);
  `apps/worker/engine_manager.py` carries it out and measures each transition's VRAM change.
- **Decision F:** `core/worker/gaming.py` (manual setting over auto; pause when others' VRAM
  passes the threshold, resume after it stays below for the hold time; `VramAccount` = device
  use − baseline − ours); `/internal/v1/control` (the worker reports and picks up the setting),
  `/api/worker` (for the redesigned PWA), `python -m readaloud.apps.cli.gaming on|off|auto|status`
  and `scripts/gaming.bat`. CPU narration while paused is `worker.gaming.cpu_narration_while_paused`.
- `python -m readaloud.apps.server` runs the new server (localhost by default).

**Changes from the proposal and the phase 1 code:**
- Acquire runs from a per-work request table, not from jobs in the `acquire` pool. A chapter's
  URL is only known after fetching the one before it, so a per-section job queue didn't fit; the
  table is just as restart-safe and needs no leases (one server process).
- SQLite sessions are now `BEGIN IMMEDIATE`. With the worker's concurrent results, deferred
  transactions failed with "database is locked" when two tried to upgrade at once (found by the
  end-to-end test). Sessions now queue on the 30 s busy timeout; reads are serialized with writes,
  which is fine for one household.
- The validate gate runs on the server when a translation arrives, rather than as its own leased
  job: it is cheap (a few ms) and must happen before a render job exists.
- The gaming toggle lives on the server (in memory: a restart goes back to auto) so the
  redesigned PWA and the command reach it the same way; the worker polls it.
- Two validate false positives, found by the gaming-mode run (22–32 of 60 chapters bounced to
  "error"): full-width separators counted as CJK, and an empty speech block (a speech rule
  deleting "(To be continued.)") was treated as dropped. Lines without Chinese now skip the
  translation checks, speech prep makes full-width forms plain and drops CJK punctuation (never
  Chinese characters), and an empty speech block is allowed. Tests cover both.
- `GamingMode.settle` sets the ignore-window instead of extending it: after vLLM started,
  readings were being ignored for the whole 15-minute start timeout.

### D10 (2026-12-12): phase 2b part 1, finishing before the cutover

Branch `restructure/phase-2b` (from `phase-2a`). Nothing in production changed.

**Narration loops.** `worker.render_loops` sets how many render loops the worker runs. Each loop
has its own TTS engine instance, because `KokoroEngine` holds a lock per instance, so loops sharing
one engine would take turns. Gaming mode stops every loop from leasing and unloads every engine;
`test_render_loops_run_side_by_side_and_gaming_mode_pauses_every_loop` checks this with 3 loops.
Default 2: two threads give 1.2×, two separate worker processes 1.8×.
`tts.cpu_threads` (default 1) stops PyTorch's idle CPU threads spinning on about 7 cores. Details
in [PERF_LOG 2026-12-12](PERF_LOG.md#2026-12-12-narration-loops-threads-vs-processes-p3-phase-2b).
Running the loops as subprocesses is a design question for Port (open item D14).

**Chapter addresses for recovered chapters (D7, D9 resolved).** The 1,251 sections that
migration 0004 recovered had no `source_ref`, so neither "check for updates" nor the acquire
pool could continue past them.
- *Port:* `Source.table_of_contents(url) -> list[TocEntry(url, title)]`, for sources with
  `has_toc`. The base adapter fetches the book page and follows `full_toc_url` when the page
  shows only part of the list.
- *funs.me:* the book page lists only the first 30 chapters. Its "顯示完整章節列表" button goes
  to `/book/showall.html`, which marks the session "show all" and redirects back to the
  referring book page, now listing every chapter (sometimes on the alias host `fun8.us`). Sent
  without a Referer it answers 500. So the fetchers gained an optional `referer`, and the
  adapter asks for the full list in the same session, with the book page as referrer.
- *Matching rule* (`core/sources/url_backfill.py`, pure): a missing section takes the list
  entry at its number plus the offset of the nearest known section. Addresses compare by path,
  so an alias host still matches. It stays unmatched, with a reason, when there's nothing to
  line up with, when the known neighbours below and above disagree on the offset, when the
  position is outside the list or already taken, or when a stored title contradicts the entry's.
  Titles agree on a prefix, since the old scraper cut long titles short, and "Untitled" counts
  as no title.
- *Where it runs:* migration 0006 at cutover (it needs a `toc_lookup` option, which the migrate
  CLI provides; without one it refuses rather than being recorded as applied, unless
  `skip_url_backfill` is set). It also runs from `python -m readaloud.apps.cli.backfill_urls`
  (a dry run by default) at any time. The SQL is in `adapters/persistence/sqlite/url_backfill.py`;
  the lookup that fetches through the source adapter is in `apps/cli/toc_lookup.py`, with an
  optional cache so a dry run and the real run see the same lists.
- *Result on a dev copy:* all 1,251 filled, 0 unmatched. Each of the three works has one
  consistent offset. Book 1286 (Strongest Abandoned Young Master): 2,393 list entries, 1,135
  known chapters line up at offset 0, and 1,249 filled. Books 1024 and 2139 have offset −1 (no
  prologue entry), 1 chapter each. There is **no chapter 2,393**: list entry 2,392 is the last,
  titled "第二二六六章 你在哪裡（大結局）" (the finale), and its page has no "next" link. A
  "check for updates" through the acquire pool now finishes `done` with no new chapter; before,
  it failed with "the last chapter has no source URL".
- *Live requests:* the chapter lists, then 1 chapter page for the "next" link
  (`bench/results/phase2b/url_backfill.json`). Lists are cached in `dev-data/work/url_backfill/`.

**Drag-to-reorder.** `pwa/sortable.min.js` (SortableJS 1.15.6) differed from the official build in
two places. An extra `}` in the drag-over handler (byte 25,322) made it a syntax error, so
`Sortable` was never defined. A `?` had become `&&` in the shift-select code (byte 42,358). The
version and path were right; the file itself was corrupt, apparently hand-edited or badly
copied. It is replaced with the official build, which is now byte-identical (SHA-256 checked).
The app shell is fetched network-first, so devices get the fixed file without a cache bump.
Why it seemed to work sometimes: after the error, the page loads SortableJS from the jsDelivr CDN
as a fallback. `bench/rehearsal/pwa_reorder_check.py` drives the queue in headless Chromium
against the new server, dragging the last work above the first, then reloading:

| `sortable.min.js` | CDN | Page error | Drag reorders, saved after reload |
|---|---|---|---|
| before the fix | blocked | `Unexpected token 'function'` | **no** (`Sortable` undefined) |
| before the fix | reachable | same | yes, via the CDN copy |
| fixed | blocked | none | **yes** |

So in production, drag worked only when a device could fetch the CDN copy. The fix makes the
local file work on its own.

**/api/v2 skeleton** (`apps/server/routes/v2/`, `docs/api/v2.md`): read endpoints for works,
sections (paged, with stage records, computed status and the latest render), a section's active
jobs, renders (MP3 and alignment file) and the queue, plus the signed-in user's library: list,
add, remove, and progress get and put. `GET /api/v2` returns the list of what isn't built yet.
Removing a library entry hides it: migration 0007 adds `library_entries.removed_at`, and adding
the work again brings back its progress, marks and tags. This is a **schema change**, a nullable
column, made because the handoff asked for remove and nothing may be hard-deleted: for Port's
review. Status values are still the compat API's; the new vocabulary is listed as unfinished.
Contract tests compare v2 with the compat routes on the same fixture.

**Production config safety.** The live database is on the server's local disk on purpose
(SQLite over the network share risks corruption), and only `data_dir` is on the shared drive.
`apps/server/startup_checks.py` makes the new server refuse to start, exit code 78, when:
- the database file doesn't exist. The check opens it read-only, so it never creates one.
- it exists but has pending migrations, or isn't a database at all.
- in production (`require_login` on), `database_path` or `data_dir` is relative.

New databases are made on purpose with `migrate --create`. The unit file in `CUTOVER.md` has
`RestartPreventExitStatus=78`, so a refused start doesn't loop. `config.yaml.example` shows the
production layout with generic paths: the database on local disk, `data_dir: /data`, and a bind
to `127.0.0.1`.

**Cutover plan:** `docs/restructure/CUTOVER.md` has the checklist with a check per step, the new
unit file in full plus its diff, rollback (about 10 minutes, back to tag `1.0.0`), the cleanup
after the window, and the open questions for Alan. Machine-specific values go in the gitignored
`CUTOVER.local.md`. Binding to localhost changes one more thing: the worker can no longer reach
`/internal` at `http://<server>:8800` and has to go through `tailscale serve` (open question 2
there, and D13 here).

**Also:** the PC's hostname, used as a worker id in tests and a bench config, was replaced with
generic ids. The bench scripts now migrate their copies with `skip_url_backfill`.

### D12 (2026-12-12): the catalog model, a refinement of decision 2 (content vs library)

**Decided by Port and Alan:** a model like a household media server. Everyone can browse the
whole **catalog** of works; each user keeps their own **shelf** (library entries). Decision 2
already split shared content from per-user library entries. This adds who may *see* a work.

**The rules** (`core/catalog.py`, pure):
- A work's `visibility` is `catalog` (everyone sees it) or `private` (only `added_by` sees it).
- **Defaults** (`default_visibility(kind)`): works from web sources go to the catalog; uploads
  (future: EPUB, PDF, MOBI) are private to whoever added them.
- `can_see(work, user)`: catalog works, plus the user's own private ones. Every feature uses it;
  another user's private work answers 404 everywhere, as if it didn't exist.
- **Sharing** (`visibility_change_refused`): only `added_by` changes a work's visibility. Private
  → catalog is always allowed. Catalog → private is refused while other users have the work on
  their shelf, because it would vanish from their libraries.

**Data:** migration 0008 adds `works.visibility` (NOT NULL, default `catalog`, CHECK) and
`works.added_by` (references `users`), with an index. Migrated works are all `catalog` (all are
web serials), added by the main listener (Alan). The migration finds him without naming him in
code: the import already records the user with the most activity as the owner of the old shared
tags (`compat_settings.tags_owner`). Phase 2b part 1b: that is a guess, so the migrate CLI's
`--catalog-owner <login>` (option `catalog_owner`) sets it explicitly; the report and the console
name the chosen login, whether it was given or guessed, and how many works it was applied to, and
the cutover checks it before continuing. On a fresh dev copy the guess picks the only user left
after the import (Alan's login), for all 122 works.

**API** (`/api/v2`, `docs/api/v2.md`):
- `GET /catalog`: what the caller can see, by title, with filters (text in title, original
  title or author; kind; site; source language; on or off my shelf) and paging.
- `POST /library` with `work_id` or `url`: a URL already in the catalog, in any spelling,
  matched by canonical identity, only creates a library entry. No acquire request, no jobs, no
  queueing, no GPU work; a test checks the job, acquire and queue counts don't move. A URL not in
  the catalog answers 404 (adding new works isn't in v2 yet).
- `PUT /works/{id}/visibility`: share or unshare.
- Every existing v2 route filters by `can_see`: works, sections, renders, audio, the library and
  the queue.
- `added_by` is shown to the caller only as `added_by_me`, never as another user's login.

**Compat routes and the current PWA:** unchanged in behavior. A work added through the old "Add
novel" now records `added_by` = the caller and the default visibility (`catalog`). The compat
routes don't filter by visibility; that's safe while every work is a web serial (all `catalog`),
and private works only arrive with uploads, which come with the redesign. (Open item D11 is the
compat routes ignoring a removed library entry; same reasoning.) The catalog screen comes with
the frontend redesign.

Tests: `tests/compat/test_catalog.py` covers the rules, 0008 on the fixture, private works
invisible on every v2 route, the filters, add-by-URL without fetching, sharing, and the compat
add route.

### D17 (2026-12-12): phase 2b part 1b: Port's and Alan's answers before the cutover

**Port's answers to part 1:**
- **Narration as processes:** post-cutover (D14).
- **History:** rewrite the unpushed commits, don't squash.
- **0007 and 0008:** approved, with an explicit catalog owner.
- **A removed work comes back when played:** yes (D11).
- **A worker token on `/internal`:** yes (D13).

What was built for each:
- **Worker token** (D13): `internal_api.token`, `contracts/v1/auth.py`, middleware on `/internal/*`,
  sent by the worker and the gaming command; production refuses to start without a proper one.
- **Re-add on play** (D11): in the library repository, so the compat routes and /api/v2 both do it.
- **Catalog owner** (D12): `migrate --catalog-owner <login>`. The report and the console name the
  chosen login, whether it was given or guessed, and how many works it covers. The cutover passes
  it explicitly and checks the line. On a fresh dev copy the guess is Alan's login (122 works).

**Alan's answers** (CUTOVER.md "Questions for Alan: answered"):
- `tailscale serve` targets `localhost:8800` and forwards every path, so the worker uses the serve
  URL, and direct access to port 8800 stops at the cutover by design.
- `/data` is a network share whose file server restarts around Sunday midnight, and a cron job then
  restarts read-aloud. So:
  - `RequiresMountsFor=/data` stays in the unit file;
  - the cutover is any evening but Sunday, finished well before midnight on a Saturday;
  - the checklist confirms the cron job still names `read-aloud`;
  - after the first weekly restart in the rollback window, a check of the service and worker
    (CUTOVER.md 8b).
- The real server config has site aliases and `ttkan.co: use_browser: true`. Both are kept and
  are now in `config.yaml.example`, with a test per alias (`tests/unit/sources/test_aliases.py`).
  Its relative `database_path`, `0.0.0.0` bind and `celery` section are dropped in the new config.
  D16 is what aliases don't cover yet.

**The share dropping out.** I checked what happens when `/data` disappears mid-work, and closed two
gaps (`tests/compat/test_share_outage.py`):
- The server records a narration only once it can see the MP3 with the size the worker reported,
  plus its timing file. Before, it recorded whatever the worker said. Otherwise it answers 503
  and records nothing; the lease stays and is retried.
- The timing file is now written under a temporary name and renamed, as the MP3 and the section
  JSON already were. A half-written file never has a final name.

What was already right, now tested:
- a result whose files can't be written fails as a whole (one transaction, 503), and the lease
  expires back to pending and is leased again;
- a failed write on the worker is a retryable failure;
- the restart after the share returns releases every lease.

### D18 (2026-12-13): phase 2b part 2: alias dedup, reliable tests, final dry run

- **Alias dedup (D16, decided):** a work's identity uses the canonical domain from config; adding
  by an alias URL finds the existing work, and the import merges alias duplicates with the usual
  rule and reports them. On the production backup: **0** works were on alias domains, so nothing
  merged (`final_dry_run.md`).
- **Gaming-mode tests:** they were flaky because the worker read the real clock
  (`time.monotonic`) for gaming mode's hold and settle windows, slept for real (2 s after
  unloading Kokoro, 1–10 s in the loops), and the tests ran the worker's threads against
  wall-clock waits. Under load (CALVIN on the GPU, a busy CPU) a control tick could land outside
  a window. Changes:
  - The worker and the engine manager take an injectable `clock` and `sleep`; production
    defaults are unchanged.
  - Each loop's single step is a method (`translate_once`, `render_once`).
  - The two gaming tests drive the worker step by step on a fake clock: no threads, no real
    sleeps, no long polls.
  - They now check the 300 s hold exactly (paused at 299 s, resumed at 301 s), and that no lease
    is taken while paused.
  - Results: the full suite passed 5 times in a row (392/392 each) with CALVIN running. The two
    tests went from about 70 s to about 9 s.
- **Final dry run:** `docs/restructure/final_dry_run.md`. All migrations on the 2026-12-12
  production backup in about 50 s; two runs identical; 11/11 invariants and every post-migration
  check pass; 0 server errors on 2,335 reads. CUTOVER.md has the expected counts.

### D19 (2026-12-30): starting and stopping the worker

**Why:** the cutover showed two problems on the worker PC. `start_worker.py` still started the old
Celery worker, and Ctrl+C didn't stop the new one, so the way out was to close the window, which
could leave vLLM holding ~18 GB of VRAM.

**What changed:**
- **Start:** `start_worker.py` runs `readaloud.apps.worker` with `config.worker.yaml`. The Celery
  launcher is only in `1.0.0` now; a rollback checks that tag out on the PC (CUTOVER.md section 8).
- **Ctrl+C:** the main thread waited on an event without a timeout, which Windows never interrupts
  to run Python's signal handler. It now waits in half-second slices (`apps/worker/stopping.py`).
- **Clean stop:** no new leases, chapters in progress get up to 60 s, then vLLM and Kokoro unload.
  A second Ctrl+C skips the wait. Loops that are only long-polling aren't waited for, so an idle
  worker stops in seconds. A vLLM start in progress is cancelled instead of waited out.
- **vLLM ignores the worker's Ctrl+C** (its own process group). Before, it got the same signal
  and died under the chapters the worker was trying to finish.
- **Closing the window:** Windows allows about 5 s, so a console handler launches the vLLM stop
  command as a separate process that outlives the worker. The chapters in progress are lost and
  leased again after 10 minutes.
- **Narration got in the way twice**, found by testing with the real Kokoro. The Intel Fortran
  runtime it loads installs its own close handler, which ended the process before our cleanup ran;
  `FOR_DISABLE_CONSOLE_CTRL_HANDLER=1` turns that off. And Ctrl+C reached ffmpeg and cut off the MP3
  being written; it now has its own process group too (2 of 2 encodes failed before, 2 of 2 finish now).
- **Only our vLLM is stopped:** the stop command matches our port as well as `vllm serve`.
- `scripts/gaming.bat` uses `config.worker.yaml` by default when it exists.

**Results** on the worker PC with the real vLLM and Kokoro (one or two runs per case):

| Case | Result |
|---|---|
| Ctrl+C while translating and narrating (before the ffmpeg fix) | exit in 15 s, VRAM freed; one narration cut off |
| Ctrl+C while vLLM loads | exit in 39.5 s, after 2 narrations finished |
| Closing a console window | vLLM gone in 0.5 s, VRAM freed in 0.7 s |
| Closing a Windows Terminal window | vLLM gone in 1.2 s, VRAM freed in 1.4 s |

**Limits:** a chapter cut off by closing the window, by a second Ctrl+C or by a cancelled vLLM start
uses one of its 3 attempts, so Ctrl+C is the gentler way to stop. The ffmpeg fix was tested on
real encodes, not yet in a full worker run.

### D20 (2026-12-30): voice previews are made ahead of time

**Why:** the play buttons in Settings failed on the live site. The preview route ran Kokoro inside
the server process, and the server has no audio packages (they belong to the worker). The cutover
didn't cause it: the route came over from the old app unchanged.

**What changed:**
- `python -m readaloud.apps.cli.voice_previews`, run on the worker's machine, makes one MP3 per
  voice at `previews/<engine>/<voice>.mp3` in the data dir. It uses the CPU, so it doesn't take
  GPU memory from a running worker.
- The server's preview route (`routes/compat/voices.py`) only sends that file. If it is missing,
  the route answers 404 and names the command.
- The clips use the same engine adapter, sentence-by-sentence rendering, speed and `lang_code` as
  chapters, so a preview sounds like the narration. The old route gave British voices British
  pronunciation, which chapters never had.

**Alternatives:** installing Kokoro and PyTorch on the server (gigabytes on a small disk, for
25 short clips); asking the worker for a preview on demand (a new message type, and no preview
while the worker is off or paused).

**Limits:** the clips don't follow a changed `tts.speed` by themselves; run the command with
`--force`.

**Results:** on the worker PC, 24 of 25 clips in 100 s on the CPU with the worker running: 9.4 to
14.0 s each, 2.1 MB in all. The 25th showed that the voice list had a voice Kokoro doesn't have:
British Onyx (`bm_onyx`). Choosing it would have broken narration. It is now the American
`am_onyx`, grade D in Kokoro's own list, in `app/api/settings.py` and the two snapshots that list
the voices.

**Tests:** `tests/compat/test_voice_previews.py`; the `test_voice_preview` compat snapshot changed
on purpose (`tests/compat/README.md`).

### D21 (2026-12-30): the redesigned frontend: shelf, book page and player

**Why:** the current app looks stitched together (every button the same weight, rare tools crowding
the chapter list, no jump in long novels). Port and Alan picked the "Bound books" direction and
tried a clickable prototype of the whole app; its layout is settled. This is the first piece of
the real one: shared parts first, then one screen at a time.

**What was built** in `web/`:
- **Shared parts:** all colors, type and sizes in `css/tokens.css` (light and dark); buttons,
  covers, tab bar, bottom sheet, message with Undo, empty and problem screens in `js/parts/`.
  `parts.html` shows them all on one page.
- **Shelf:** resume the last book played in one tap, with chapter and time left; the other books
  with progress; search by title, original title or tag; filters for state and tags.
- **Book page:** every chapter in one scroll, opening at the current one, with Alan's "Jump to" menu
  and a number box. Chapters load 100 at a time, and only the rows near the screen are drawn.
  Reading marks, tags, renaming, redoing a chapter and fetching more are behind the three dots.
- **Player:** speed, sleep timer (minutes or chapters), water lock, lock-screen buttons, and the
  Driving screen with three big buttons (side by side when the phone is on its side). It keeps
  playing across screens, with a small player at the bottom of the others.
- **Problem screens**, the same on every screen: server unreachable, no Tailscale login, server
  error. Each has Try again. The player also says when the server is up but the audio file is missing.
- The other screens say they aren't built yet.

**Choices:**
- **Plain ES modules, no framework and no build step**, as in `pwa/`: no new dependencies, and
  the server can serve the folder as it is. `js/dom.js` (21 lines) builds elements and only ever
  inserts text, so a title or tag from a website can't become markup.
- **`/api/v2` first, through `js/api.js`.** What v2 can't do yet (read marks one at a time, renaming,
  redoing a chapter, fetching more) uses the current API, grouped at the end of that file.
- **Two new v2 routes:** `PUT /library/{id}/tags`, because the old API keeps one set of tags for
  everybody, and `POST /library/{id}/listened-through`, because marking 1,125 chapters as read
  one by one is 1,125 requests. The rules for a tag moved to `core/tags.py`, used by both APIs.
- **Carried over from the current player**, since they came from real use: 15-second skips on the
  lock screen's track buttons, a Web Lock while playing, saving every 10 s, "read" at 90%, and the
  next chapter downloading ahead. Skipped chapters that aren't ready stay skipped.
- **Opening the player doesn't save.** Only listening, seeking or a new speed does, so a phone left
  open can't undo the place another device saved.
- **Fonts are in the repo** (Literata and Hanken Grotesk, OFL, 162 KB): no request to Google.
  Chinese titles use the phone's own font, since a bundled one is over 1 MB.
- **Previewed through `dev_proxy.py --dir web`.** The server doesn't serve it, so merging changes
  nothing on the live site.

**Found on the way:** `/catalog` allows at most 500 works per page and answers 422 above that. The
test against the real server caught it; tests with made-up answers had passed.
Chromium sometimes answers the first seek after loading by starting at 0 (3 of 48 tries, with a real
file server), which would lose the listener's place. The player now checks where it landed and seeks
again (0 of 64 after).

**Limits:**
- Notes, word fixes, read-along, a choice of sort order (now: last played first) and offline use
  come with later screens.
- The live server (2.0.1) doesn't have the two new routes. Previewing against it, tags and "Mark
  everything before this as read" answer with an error until this is deployed.
- Checked in Chromium at 390 and 320 px, not on a real phone. Background playback
  and the lock-screen buttons can only be judged there.
- When it replaces `pwa/`, the old service worker has to be retired, or it keeps serving the old app.

**Fixed after GitHub's automatic review of the pull request** (8 findings, all real; each has a test that
failed before):
- An answer that came late could put a chapter of one book in the player under another book's name, or
  replace the book just opened with the last one played. Late answers are now dropped.
- A place that couldn't be saved while paused was lost silently. The app now says so and tries again for
  10 minutes; after that it could undo a newer place from another device.
- The sleep timer didn't save the chapter it stopped at. Two tags tapped quickly kept only one. Near the
  end of a chapter, a slow answer about the next one was asked for again and again.
- The book page asks for the book's counts every 15 s while it is on screen, and fetches the chapters in
  view again when they changed. Rows added while scrolling up are now in reading order for the keyboard.

**Tests:** `tests/web/` (39) and two in `tests/compat/test_api_v2.py`. The browser tests run in Chromium against the real server on the migrated fixture.

### D22 (2026-12-30): the new frontend's catalog, adding a book and queue

**What and why:** the next screens of D21, in the settled layout.
- **Catalog:** every book the listener may see, with the server's own search. One tap puts a book on
  the shelf. Long catalogs come 60 at a time.
- **Add a book:** a link and, if wanted, how many chapters. A link the catalog already has only goes on
  the shelf, with nothing fetched. The sheet names the sites that work and refuses others right away;
  before, an unsupported link became an empty book that failed later.
- **Queue:** order, progress, move up and down, pause, and remove with Undo (back to its old place, still
  paused if it was). It refreshes every 10 s while it is on screen.
- **Whether the worker is on**, asked for on Trello: working, idle, paused (and whether that is gaming
  mode), or off and since when.
- A book page can put a book back in the queue, and a book whose chapters couldn't be fetched says so
  instead of "Getting chapters" forever.

**Server additions**, all read only, with no migration and no change to the server-worker contract:
- `GET /api/v2/worker`. `GET /api/worker` repeats the last report for as long as the server runs, so a
  PC that is switched off looked busy. The server now notes in memory when each report arrives; after
  `queue.worker_offline_after_s` (60; the worker reports every 10) it counts as off. After a server
  restart it can't tell "off" from "not reported yet", and the screen says so.
- `GET /api/v2/sources`: the configured sites, so the app doesn't keep its own list.
- `GET /api/v2/queue` also gives `original_title` and `source_lang`, for the covers.

**Limits:**
- Adding a file isn't offered: the server can't take one yet. The prototype's File tab comes with it.
- Changes to the queue still use the current API, which puts the books it is given first. Someone else's
  private book in the queue isn't shown and can slip down when others are moved. Uploads would make
  that matter; a v2 route that swaps two places would fix it.
- Undo can't put back a book that had no chapters waiting to be translated; the server refuses it, and
  the app shows its message.
- The live server lacks the two new routes until it is updated. Until then the queue leaves out the
  worker's line, and the add sheet leaves out the list of sites.
- Checked in Chromium at 390 and 320 px, light and dark, not on a real phone.

**Tests:** `tests/web/test_catalog.py` (13), `tests/web/test_queue.py` (15) and three in
`tests/compat/test_api_v2.py`. No test fetches from a real site.

### D23 (2026-12-30): the new frontend on wide windows

**Why:** on a desktop browser the new app was a phone-sized column in the middle of the page. Port chose
this layout from pictures of a working draft.

**What was built** (`css/wide.css`, `js/parts/dock.js`; phones are unchanged):
- **From 720 px:** the tabs become a menu on the left, and books and catalog rows fill the width. The
  small player stays at the bottom.
- **From 1100 px:** the whole player stays open on the right of every screen. After a reload the last book
  waits there, paused, so the shelf leaves out its own Resume. Playing something no longer changes the
  screen. Lock and Driving are left out: they are for a phone.
- **From 1320 px:** the book page puts the book beside its chapters.

**Choices:**
- The player on the right outlives the screens, so moving around never redraws it. On a narrower window it
  is empty: a phone doesn't load audio for a player nobody sees.
- **A paused player follows a newer place from another device** when its window is used again. A desktop
  tab can stay open for days; pressing Play would have gone on from the old place and saved it over the
  phone's newer one. A player that is playing, or has a place of its own to save, is left alone.

**Limits:** no keyboard shortcuts yet (space to pause, arrows to skip). Checked in Chromium from 720 to
1920 px, not in other browsers.
A phone on its side is wide enough for the menu on the left too.

**Fixed after GitHub's automatic review of D22 and D23** (6 findings, all real; each has a test that failed
before):
- Adding a link to a book whose chapters were still being fetched started the fetch over, with a new chapter
  limit. Now only a fetch that failed is tried again.
- Two quick taps could add the same books to the catalog list twice. Typing in the add sheet turned its button
  back on while a book was being added.
- Moving a book in the queue twice quickly sent both orders at once, so the older one could win. Changes now go
  one after the other.
- Pressing Play while a newer place from another device was loading was overruled by it. Play now wins.
- The queue's refresh lost the keyboard's place when it was on a title.

**Tests:** `tests/web/test_wide.py` (45; 35 of them check that nothing is cut off, 5 screens at 7 widths).

### D24 (2026-12-31): the new frontend's settings, notes, word fixes and read along

**What and why:** the last screens of D21, in the settled layout. No screen is a placeholder any more.
- **You:** light or dark, the speed for new books, gaming mode, and the voice with a sample of each. Choosing
  a voice can be undone.
- **Notes:** about the whole book or a chapter, private unless shared, with Undo after deleting. A note that
  isn't saved yet survives leaving the page.
- **Word fixes:** for one book or every book, for the translation or the pronunciation. They save by
  themselves, and clearing the Find box deletes one (Trello), with Undo. A new fix waits for its button: half
  a fix would cut a word out of the book.
- **Read along:** the text with the sentence being heard marked. A tap on a sentence goes there. The page
  follows the voice until the reader scrolls; a button returns to it.

**Server addition:** `GET /api/v2/sections/{id}/text`, read only; no migration, nothing changed for the worker.
The timing file has times and lengths but no words, so `core/read_along.py` splits the text the way
`render_input` did and matches the two.
- It shows the translation, not the respelled words of the pronunciation fixes, and puts back the closing
  quotes that the narrator's sentence split drops.
- The times are used only if the sentences are the same ones per paragraph and as long as they were. For text of
  the old app, whose spoken form isn't stored, a few may differ, since a fix may have been added later.

**Limits:**
- Chapters narrated by the old app have no times. Their text shows, with a line saying why nothing is marked;
  narrating them again adds the times.
- **The voice is one for everybody**, as today. A voice per person would need its own narration per voice.
- **A pronunciation fix doesn't reach a finished chapter through "Narrate again"** when the new worker
  translated it: its narration text was stored with the fixes of that day. "Translate and narrate again" picks
  it up, and the screen says so. In the old app, narrating again was enough. Applying today's fixes in
  `render_input` would bring that back; the text would then skip the validate step, so that needs a decision.
- The voices' grades aren't shown: several are known to be wrong (D20).
- Checked in Chromium from 320 to 1920 px, light and dark, not on a real phone.

**Before `web/` can replace `pwa/`:** update the live server (routes of D21, D22 and D24), try it on a real
phone (sound with the screen off, lock-screen buttons, the water lock), serve `web/` and retire the old service
worker, and decide whether offline use is needed on the first day.

**Fixed after GitHub's automatic review of the pull request** (9 findings, all real):
- The times of older audio could be put on newer text whose sentences happened to be as long. They are now used only
  when the audio was made from the text the chapter has now, going by the recorded hashes.
- A shorter respelling can move the point where a very long sentence is cut. Such a paragraph is now shown as
  it was narrated.
- Sentences in read along can be reached and chosen with the keyboard, and dragging the scrollbar also stops
  the page from following.
- Quick changes to gaming mode, the voice or a word fix go to the server one after the other, and the fixes
  are read again only after the last one is saved. A fix that can't be moved to one book leaves no copy behind.
- The speed on the You page follows the player beside it.

**Tests:** `tests/web/test_you.py` (8), `test_notes_words.py` (11), `test_read.py` (10), 21 more widths in
`test_wide.py`, `tests/unit/core/test_read_along.py` (10) and one in `tests/compat/test_api_v2.py`. Some waits in the
browser tests were waiting for nothing: Playwright takes a promise for a yes. They now use `made_up.until`.

### D25 (2026-12-31): switching the server to the new frontend

**What and why:** the change that lets `web/` replace `pwa/`. Merging or deploying it switches nothing on.
- **While the first app is the one served, the new one is at `/new/`**, on the same server and data, so it can be
  tried on a phone before anyone's app changes.
- **`server.frontend`** is `pwa` (the default) or `web`. Set it and restart to switch; set it back and restart
  to undo. Both apps use the same server and data, so going back loses nothing.
- **The first app's service worker** sits on every phone that used the app and keeps copies of it. `web/sw.js`
  has the same name, so browsers fetch it as an update: it deletes those copies and removes itself. The new app
  has no worker. In Chromium this took about 3 seconds after the new app first opened.
- **On the home screen** the new app has a manifest with the same start address, so a phone that has the first
  app keeps one app; its name and icon follow when the phone refreshes them. iPhones keep the old icon
  until the app is added again.

**Decided by Port (2026-12-31):** offline use isn't needed from the first day. Chapters the first app
kept on a phone are deleted by the switch.

**To switch, once Port says so:** deploy, set `server.frontend: web` in the server's own config, restart, open
the app on a phone, close it and open it again. An app left open keeps showing the old one until it is reopened.

**Deployed so far (2026-12-30, 6:25 PM Central):** the live server runs `1b1d7a2`, so it has the routes of D21, D22
and D24, which those entries still call missing. It does not have this entry's changes yet.

**Limits:** checked in Chromium with the real old app and its worker, not on a phone. `web/sw.js` has to stay
for as long as a phone might still have the old app.

**Tests:** `tests/web/test_switch.py` (4).

### D26 (2026-12-31): reading doesn't wait for the worker

**Why:** the app froze for seconds while the worker asked for work (numbers in PERF_LOG, 2026-12-31).
- **`SqliteStore.reading()`** is the session for code that changes nothing. It takes no write lock and refuses writes.
  New GET routes use it; `session()` is for changes. Files on the share are read after it has ended (`section_docs.doc_reader`).
- **`lease_candidates` takes a limit** and may leave out jobs the rules wouldn't pick. The rules stay in the core.
- **`/api/v2`:** a work has the caller's library `entry`, and an entry has `original_title`, `source_lang`,
  `acquire_state` and `visibility`. No message between server and worker changed, and no migration is needed.

**Tests:** `tests/compat/test_while_the_worker_is_busy.py` (10), `tests/unit/persistence/test_lease_candidates.py` (14), two in
`tests/compat/test_api_v2.py`.

### D27 (2026-12-31): chapters already read keep their place

In the new app's chapter list, chapters marked Read were drawn over other rows (Alan's screenshots). The read-along screen and
a read chapter's row shared the class `read`, so the screen's layout replaced the row's own position. The screen's class is now
`read-along`. No other class is shared between a screen and a chapter's row. The tests had looked at the text and scrolling of the rows but not
at where each one is; `test_chapters_already_read_keep_their_place_in_the_list` does, and fails without the fix.

### D28 (2026-12-31): the books' real covers

**Why:** the new app drew a stitched cover for every book, although 116 of the 122 books on the live server have a picture from
their site. The step that fetched title and cover for a new book had also been lost in the restructure (new books stayed "Untitled Novel").
- **`Source.work_info(url)` and `fetch_cover`:** each site says where its book page and picture are, behind the existing capability
  `has_cover` (funs.me, ttkan.co, ixdzs8.com, piaotia.com). A site that fails here doesn't stop the chapters.
- **When:** before a new book's chapters are fetched. Books still without a cover or title are asked about once after each server start,
  when no chapters wait. Only what is missing is filled in, so a typed title stays.
- **What is kept:** JPEG, PNG, WebP or GIF up to 5 MB, recognised by its content, as `covers/<work>.<kind>` in the data folder.
- **Where a picture may come from:** a site's page names the address, so `adapters/sources/download.py` only asks public addresses
  (checked again at each redirect, never this server, the home network or the tailnet) and stops at the size limit.
- **`GET /api/v2/works/{id}/cover`** respects `visibility`; `cover_url` is on works, library entries and queue items.
- **In the app** the picture lies over the stitched cover, which still shows while it loads, if it fails, and for books without one.
  The lock screen shows it too.

**Checked** on made-up pages that follow what the four sites show; the live server will show whether the books without a cover get one.

(D25: the switch to the new frontend was made on 2026-12-30.)

### D29 (2026-12-31): English titles again

**Why:** the old app translated chapter titles and book titles; the new worker had no step for it, so none of the 5,728 chapters it had
translated by 2026-12-30 has an English title. Another 2,255 titles from the old app have Chinese left in them.
- **Contract v1 gets one more kind of work, `TitlesInput` / `TitlesResult`** (up to 40 titles at once, chapters and books). It is only sent to a
  worker that declares `supports_titles`, so an older worker keeps working and v1 stays v1.
- **Titles aren't jobs.** They need no lease in the database, no attempts and no migration: `apps/server/title_desk.py` hands them out beside the
  chapters, and a lost one is found again. It searches once after a start and then hourly, a short session per book (0.09 s at most with
  80,950 translated chapters on made-up data); a chapter whose translation just arrived is added directly.
- **The number is read by us** (`core/titles.py`): only what follows 第…章 is translated, and "Chapter 596: " is put before it.
  A book's or volume's name before the number is dropped (6,776 of the 70,734 Chinese titles on the live server have the number further in),
  as are authors' notes like （求月票）.
- **Same rules as the text:** the pinned translations apply, the token block is on, and Chinese, toned pinyin or an overlong answer is asked again
  and then left out. The old title stays in that case, until the next start.
- **A book's title** is replaced only while it is Chinese; the original goes to `original_title`.

**Tests:** `tests/unit/core/test_titles.py` (21), `tests/compat/test_titles.py` (5), with a scripted model. Tried with the real one on 80 titles from the live server
(PERF_LOG, 2026-12-31).

A second read before merging found three small problems, all fixed: an error while handing out titles lost the chapters leased just before it,
a result that couldn't be stored left the worker counting itself busy, and a chapter title typed meanwhile was overwritten (3 more tests).

### D30 (2026-12-31): dragging books in the queue

**Why:** the redesign had only buttons that move a book one place, slow in a long queue. The old app could drag (with SortableJS).
- **A handle on each book** (`web/js/parts/drag-handle.js`, pointer events, no library): works with a finger and a mouse. Only the handle takes the
  touch, so the rest of the row still scrolls the page. Near the top or bottom edge the list scrolls along, faster the closer it is.
- **Nothing is sent or redrawn during a drag:** the ten-second update waits, and dropping sends one new order. Escape, or the phone taking the
  touch away, puts the book back.
- **The buttons stay** for keyboards and screen readers, with a new one that moves a book to the top.

**Tests:** 5 new ones in `tests/web/test_queue.py`, with real touch events for the phone: a drag, a 30-book queue scrolled to the end and back,
touching beside the handle, Escape and an update during a drag, and "to the top". Not tried on a real phone yet.

### D31 (2026-12-31): books from files: EPUB and MOBI

**What:** "Add a book" takes a file as well as a link. The readers come from Port's PDF Reader project; PDF follows in the next step.
- **The seam:** a new port, `core/ports/document.py`. A `DocumentReader` recognises a file by its content (never its name) and returns title,
  author, language, cover and chapters of plain paragraphs. One module per kind in `adapters/documents/`; the server and the app list the
  kinds from the registry, so PDF needs no change outside its own folder. Only the standard library is used.
- **An English book is not translated.** Its translate stage is recorded as `skipped`, and `gate_source` applies the pronunciation fixes and the
  last check before narration, then queues a render job. The worker and contract v1 are unchanged. A Chinese book goes through the normal
  translation. Other languages are refused with a message.
- **Chinese characters in an English book** (a paper that quotes 仁) are quotations, not a failed translation. They are left out of the narration
  and counted in the validate record, so nothing with CJK reaches TTS; the text on screen keeps them.
- **Chapters** come from the table of contents, by page or by place in a page. One over 60,000 characters (about an hour) is cut into equal parts
  between paragraphs.
- **Private by default** (D12), with "Share to the catalog" when adding and in the book's menu. The compat routes now hide other people's private
  books: they answer 404 or leave them out of lists. Moving books in the queue leaves an unseen one in its place.
- **Identity** is the hash of the file, so the same file twice is one book. If someone else has it as a private book, the second person gets
  their own copy and isn't told; that costs its narration twice, which is better than giving away what someone is reading.
- **"Again"** on an English chapter always starts from its own text, so new word fixes reach it (unlike D24's open point for translated ones).
- **No migration.** The file is kept in `uploads/`, so a better reader can go over it later. All reading and writing of files happens
  outside a database session (D26). A failed upload leaves nothing behind.
- **Problems of the original readers, fixed on the way:** percent-encoded page names, page lists taken for the contents, several chapters on one
  page, note numbers read aloud, scrambled fonts taken for copy protection.

**Checked:** the new readers against the PDF Reader's on Port's six test books (3 EPUB, 3 MOBI): no words of the text lost. The differences were 54
ornaments (`*`, `•`) and 20 words of a chapter title that was said twice. **Tests:** `tests/unit/documents/`, `tests/unit/core/test_uploads.py`,
`tests/compat/test_uploads.py` (file to audio with a scripted worker, and 24 old routes on somebody else's private book),
`tests/web/test_uploads.py`. All books in the tests are made up.

**Limits:** KF8-only files (AZW3) and copy-protected books are refused with the reason. A new book joins the end of the queue, except its first
chapter, which goes ahead. Pictures and tables as pictures are skipped. Not yet narrated with the real worker or tried on a phone.
Going back to a version before this one shows private uploads to everybody, because its compat routes don't filter.

### D32 (2026-12-31): PDF files

**What:** PDFs can be added like e-books (D31). The cleanup rules come from Port's PDF Reader: they leave out running heads, page numbers, footnotes,
note numbers, stamps in the margin, tables, figures, pull-quotes and the list of references, and put columns, cut words and paragraphs back together.
- **One 2,800-line file became `adapters/documents/pdf/`,** 17 modules of at most about 250 lines, one per job. The rules and the comments that say
  which mistake each prevents are unchanged, except that switches nobody turned off are gone. The thresholds and the stamps are in the config (`uploads.pdf`).
- **PyMuPDF** (Port: yes, 2026-12-31) is AGPL-3.0, fine while this code is public. Pinned below 2, which brings in onnxruntime and more (69 MB instead of
  26). On the server install only it, not `requirements.txt`. Without it the server starts, says so in the log, and leaves PDF out of the list of kinds.
- **The English word list** that settles a hyphen at a line's end came from misaki, which the server doesn't have. Its 205,000 words (Apache 2.0) are
  now a 595 KB file beside the code.
- **Chapters:** a paper is one chapter. A document over 60,000 characters is cut by its outline, as deep as needed to get below that on average. Outlines that
  only list page numbers are ignored, and without a usable one it is cut into equal parts.
- **Faster:** the original had PyMuPDF encode every picture again just to learn where it is. Asking for the places alone took a scanned
  paper of 25 pages from 18.5 s to 1.9 s.
- **Refused with the reason:** passwords, scans, and text that doesn't read as English (another language, or fonts that don't say which letters they show).

**Checked** on Port's 24 course PDFs against the original's output, paragraph by paragraph: 22 are identical, one is a scan (refused), and in one the
change above joined a sentence that a picture used to cut in two. The slowest is a 449-page textbook, 7 s for 36 chapters. That compares with the original, not with
the printed pages; the PDF Reader's own check found 85% of the words on those pages kept on average, the rest being mostly what is left out on purpose. **Tests:**
`tests/unit/documents/test_pdf.py`, on papers drawn in the test, and one PDF from upload to audio in `tests/compat/test_uploads.py`.

**Limits:** scans need OCR (Tesseract), not decided yet. Citations like "(Rawls 1971)" are still read aloud, which the PDF Reader leaves out: [D33](#d33-2026-12-31-uploaded-texts-are-shown-as-written-and-said-as-spoken).

### D33 (2026-12-31): Uploaded texts are shown as written and said as spoken

**Why:** speech prep was made for our own translations, which are plain prose. A paper read that way says every "(Weaver, 1958, pp. 26, 33)" aloud, and
stops after "Dr." and "p.", because every full stop ended a sentence.

**What:** a text that needs no translation goes through `core/stages/as_written.py`, with the rules of the PDF Reader's `textprep.py`:
- **Sentences** don't end at titles, initials, "e.g.", "p. 5", a list number, or before a small letter ("Is it you?" she asked).
- **Said differently:** "e.g." is "for example", "pp. 12–14" is "pages 12 to 14", web addresses are left out.
- **Citations** ("(Weaver 1958)", "[12]") are left out if the chapter has at least three. With fewer it is not a paper, and "(London, 1890)" in a novel stays.
- **Read-along still shows the text as written,** citations included. The text is cut into sentences first and each is then put into spoken form, so the two match one to one.
  A paragraph with nothing to say (a web address, "* * *") is shown and passed over.

**Told apart by the text itself:** these speech layers hold one sentence per line, each ending in a newline, and `speech_prep.prepare` splits those at the newlines. No schema or contract change,
and the worker needs no update. Translated novels are prepared exactly as before, and finished narrations keep their times. Books uploaded before this keep the narration they have.

**Checked** on the text of Port's course PDFs: every character shown is in the original, and the sentences sent to the voice match those shown in number, in all 23. Between 0 and 7 citations per document
are still read aloud, most because the PDF's text is damaged there. Not listened to yet. **Tests:** `tests/unit/core/test_as_written.py`.

**Limits:** formulas are read letter by letter, as in the PDF Reader. "Holt et al. (2011)" keeps its year, since the sentence needs the name. A sentence that ends in an abbreviation ("in the U.S.") runs on into the next.

### D34 (2026-12-31): choosing a voice works again

**Why:** every choice in Settings answered 500 since the cutover. The route was still the old app's (phase 0 bug 7): it changed the voice in
memory, then rewrote `config.yaml`, which isn't on the server (the service reads `config.server.yaml`). So the app said it failed while the
server used the new voice until its next restart.

**What changed:**
- The voice routes are the new app's (`routes/compat/voices.py`), and the old settings router is no longer mounted. The addresses and answers
  are the same, so both frontends work unchanged. Only the list of voices still comes from `app/`.
- The choice is a row in `compat_settings`, an existing table, so there is no migration. `tts.voice` in config counts until someone chooses.
  An older version ignores the row.
- **Chapters waiting for narration change too.** A render job holds its voice from the moment it is queued, and an English book queues all its
  chapters when it is added, so a new voice would never have reached it. One being narrated, and finished ones, keep theirs.

**Alternatives:** writing `config.server.yaml` instead (loses its comments, and an app that edits its own config can break its next start).

**Checked:** the server's log shows the six failed choices, all with the missing file. All 1,157 chapters narrated that evening are in Bella, so no
chapter got a voice by accident. **Tests:** `tests/compat/test_voice_choice.py`; the `test_select_voice` compat snapshot changed on purpose
(`tests/compat/README.md`).

**Limits:** one voice for everybody, as before. The database has room for a voice per book on someone's shelf, but audio is shared, so
two voices mean narrating twice.

### D35 (2026-12-31): Chapters of real e-books

**Why:** the first two novels uploaded came in badly. One has no chapters: it was cut into hours mid-scene, named after two lines of the story that its contents page lists, and
ended with its copyright page. The other had its opening pages behind the epilogue, and narrated blurbs and two lists of contents.

**What:**
- **Publisher's pages** (contents, copyright, praise, "Also by") aren't narrated (`core/book_matter.py`). A page has to say what it is; doubtful ones stay in.
- **MOBI contents** (`mobi_contents.py`): names, order and cuts come from the links of the contents page. Publishers move the front pages of a Kindle book to the end of the file, and
  only the contents knows where they were. A page it doesn't mention, among the publisher's pages at the end, goes to the front; that is a guess, but nothing is dropped.
- **Scene breaks:** a line left empty on purpose or a rule is read as a break, and a long chapter is cut at one if it is within a fifth of a part from the even place.
- **Titles that name nothing:** if more than a whole chapter comes before the first title, and the titled ones are longer than that on average, the book is cut into "Part 1", "Part 2" instead.
- **Pages with a few words** (a dedication) open the next chapter.
- **Adding a file again** now makes a new book if the reader has a newer version, instead of finding the old one. The readers are at version 2.
  Two people who add the same file before and after an update get two books.

**Checked** on six e-books and on the two novels themselves, before going live: every cut of the first (11 parts, longest 62,000 characters) falls on a scene break, the second has
its 62 chapters in order with its opening first, and no character of the story is missing in either. That trial also found that ". . ." ended a sentence (hundreds of times in each), which D33's rules now prevent. **Tests:** `tests/unit/documents/test_book_shapes.py`, on made-up books with the same shapes.

**Limits:** a blurb that doesn't say it is one is still read. Books uploaded earlier stay as they are until they are added again.

### D36 (2026-12-31): a voice per person, and several narrations of a book

**What (Port):** everybody has their own voice. A book is narrated in the voice of whoever added it, and that is what others get when they put it on
their shelf. Anybody can ask for another version in their own voice, after a warning, and everybody can switch between the versions a book has.

**No migration, contract or worker change.** The schema already had room: renders and render jobs are keyed by voice preset, a library entry has a
`preset_hash`, and `user_settings` holds the person's voice. D34's shared voice counts for those who haven't chosen.
- **Which version somebody hears** is on their library entry. Empty means nobody has chosen yet for this book, so it has one version. When somebody
  asks for a second, everybody without a choice is settled on the one they have. Somebody new gets the version with the most chapters.
- **Status is per version.** `STATUS_SQL` and the Python rules take a preset, and only its renders and render jobs count. Otherwise a second version
  would turn finished chapters into unfinished ones. A chapter your version doesn't have reads "Not ready"; it is never played in another voice.
- **New chapters** are narrated in every version somebody with the book on their shelf hears, plus those still being made. Two voices on a running
  novel cost twice the narration.
- **Changing your voice** counts for books you add from then on, and those you added of which nothing is narrated. Started books keep theirs.
- **Keeping the place:** `core/same_place.py` finds the sentence in the other version's alignment file. Old audio has none, and goes by how far into the
  chapter it was. The server moves the saved place, so it also holds for another device.
- **Stopping** a version cancels what is waiting, unless somebody hears it.

**Checked:** counts for a made-up library the size of the real one (124 books, 131,000 chapters) take 206 ms per version, against 195 ms on main.
**Tests:** `tests/compat/test_voice_choice.py` (Port's story from adding to switching, with a worker whose second voice is slower),
`tests/unit/core/test_same_place.py`, `tests/unit/persistence/test_status_sql.py`, `tests/web/test_voices.py`.

**Limits:** the place is moved for the chapter being heard, and only if the new version has it. The chapters of a second version go by the book's
place in the queue. A book whose voice was changed halfway under D34 has two incomplete versions; "Narrate the rest" completes either. "Narrate again"
does every version in use. The first app (`pwa/`) plays the chosen version but can't switch.

**First update of the server, undone after 77 s (2026-12-30, 10:08 PM Central):** every book that wasn't on one's own shelf gave an error. The query for
which version somebody new hears named a column of the outer query in the `ORDER BY` of the inner one. SQLite 3.55, where the tests ran, accepts that;
the server's 3.45.1 doesn't. With 3.45.1, 60 of the compat tests failed, so the tests were enough and the version was wrong. The query is
fixed, all tests ran on 3.45.1, and the README says to do so before an update. `tests/unit/persistence/test_which_narration.py` covers the rule itself.

### D37 (2026-12-31): Seeking that lands where it says

**Reported by Port:** in an hour-long chapter the read-along marker was seconds off the voice, and a click on a sentence started in the middle of it.

**Cause:** not the sentence times. In the real files the voice starts 0.4 s after every paragraph's time from beginning to end, without drift (236 paragraphs). It is the browser. Our MP3s have a
changing bitrate (8 to 160 kbps), and for those a browser finds a time through a table of 100 rough entries, or by proportion, and then reports the time it was asked for. In that chapter
(64 minutes) Chrome played from up to 17 s earlier and 6 s later than it said. In nine-minute chapters it was 1 to 2 s. Every place that uses a time was affected: read-along, skipping,
and going on where one stopped.

**What:** `/api/v2/sections/{id}/audio.mp4` sends the same MP3 frames behind an MP4 header, which lists every frame (`adapters/audio/mp3_in_mp4.py`, port `core/ports/audio.py`). The header is worked
out from the stored MP3 when asked for (0.05 s for an hour, plus reading the file) and the last 16 are kept in memory. The player uses it (`seekable_url`) and falls back to the MP3 if a browser can't play it.
- **Nothing is converted or narrated again.** All 57,642 stored narrations (270 GB) are exact at once, old ones too, and the decoded sound is the same bit for bit.
- **Rejected:** constant bitrate also seeks exactly, but helps only new chapters or means re-encoding the old ones, and files get about 15% bigger.
- **Not enough:** a better table in the MP3. It has 100 entries of one byte each, whatever is in it.

**Measured** in Chromium with an hour of sound that says what time it is, after eight seeks: MP3 up to 15 s off, MP4 within 0.1 s. **Tests:** `test_mp3_in_mp4.py`, `test_seekable_audio.py`, `tests/web/test_exact_seeking.py`.

**Also:** a stopping server now waits 5 s for open connections (`server.stop_after_s`). A player keeps one open, so a restart while somebody listened took 90 s.

### D38 (2026-12-31): From sentence to sentence, and keys

**What:** the PDF Reader's way of moving, for read-along: two buttons for the previous and next sentence, and keys on every screen while a book is in the player: Space, Left and Right (sentence), `[` and `]` (speed).
- **"Previous" starts the sentence again** if more than 1.5 s of listening went into it, as in the PDF Reader. A chapter without sentence times goes 15 seconds instead.
- **Keys do nothing** while somebody types, in an open sheet, or with Ctrl or Cmd. Space on a button presses the button.
- **In the text,** a sentence focused with Tab still moves the focus with the arrows and plays with Enter. After a click the arrows move the voice.
- **Left out:** volume keys (Up and Down scroll the page here, and devices have their own), a second speed that makes the voice itself talk faster (it would mean narrating again), and the headphone buttons, which stay at 15 seconds.

**Tests:** `tests/web/test_keys.py`. Needs D37: before that, a jump in a long chapter landed seconds beside the sentence.

### D39 (2026-12-31): Correcting the text in the app

**What (Port):** a pencil in read along makes the chapter's paragraphs editable. "Save and narrate again" saves them all at once and queues the chapter, in every
version somebody hears (D36). Port's first wish from the PDF Reader; there an edit lasted until the window was closed.

**Where a correction goes:** into the text that is read: the translation, or the source of a book that needed none (`core/edits.py`). Block ids stay, so read-along does too.
Text from the old app has no blocks; there a paragraph is a line. No migration, contract or worker change.
- **Nothing is lost.** The first text of every corrected paragraph stays in the section document (`meta.edits`, with who and when) and can be put back.
- **Shared, like replacement rules:** whoever can see the book can correct it, and everybody hears it.
- **Checked before it can be spoken,** but not for length or repetition: those catch a model's mistakes, and this is a person's choice. A paragraph of a translation can't be left empty,
  so every source paragraph stays covered. In an uploaded book it can: that is how a page header or a scanner's credit line goes.
- **Translating again keeps corrected paragraphs.** Putting one back then gives the new translation of it.
- **Two people at once:** a save says what each paragraph was. If that isn't so any more, it is refused instead of overwriting the other's.
- **Leaving by accident** keeps the unsaved text until the app is closed, and Cancel can be undone.

**The old audio plays until the new one is ready.** It was always kept, but the new frontend called a chapter playable only with nothing left to do, so "Narrate again" locked it. Now any chapter
with audio plays; the list says "Updating". A new narration replaces the file under the same name, so its address now has the time it was made (a browser could mix two files), and the player moves over to
it by itself: when read along sees it, or when the old file stops answering.

**Limits:** paragraphs can't be split or added. The chapter waits for its book's turn in the queue. After a big cut the place in the new audio is off by as much as was cut before it. Titles are renamed as before.

**Tests:** `tests/unit/core/test_edits.py`, `tests/compat/test_text_edits.py` (from saving to the new audio, with a made-up worker), `tests/web/test_text_editing.py`.

### D40 (2026-12-31): Only some pages or chapters of a file

**What (Port):** a few chapters of a textbook, without 500 pages going through the pipeline. After choosing a file, "Only a part" shows its chapters to tick, or takes "3-5, 8". A PDF can also be
chosen by page.
- **The rest never becomes chapters** (`core/part.py`), so nothing of it is translated, narrated or counted. The whole file is kept, as for every upload.
- **A part is a book of its own,** called "Title, chapters 3–5", with the chapter numbers of the whole. The same part again is found again; another part, or the whole, is another book.
- **The whole PDF is read either way.** Running heads and the size of the body text can't be told from three pages, and a page range keeps the names of the chapters it falls in. A
  paragraph belongs to the page it begins on, so a range starts with a new paragraph and ends with a finished one.
- **Page numbers are the file's,** from 1, as in the PDF Reader, not the printed ones: many files don't carry those.
- **`paged`** is a declared capability of a document reader. E-books have none: their pages depend on the screen.
- **What is in the file is only asked when somebody wants a part.** The file is then sent twice, which spares the server from keeping files nobody added.

**Checked** on Port's textbook (449 pages, 36 chapters): 7.5 s to look into it, the same to add 31 pages of it, cut and named as in the whole.
**Tests:** `tests/unit/core/test_part.py`, `tests/compat/test_upload_part.py`, `tests/web/test_uploads.py`.

**Limits:** more chapters can't be added to a part later; that makes a second book. A book that is on the shelf already stays whole.

**Used by Port the same day,** with a textbook of 1,152 pages: choosing works, but looking into the file takes long. No single step is slow (449 pages take 9 s, spread over all of the cleaning), so:
- **It was read twice,** to look into it and again to add chapters. The server now keeps what it read of the last file until that one is added, or another is looked into (`looked_into`).
  Choosing by page still reads it again.
- The app says that a long PDF can take half a minute.

### D41 (2026-12-31): Reading scans

**What (Port):** a PDF that is only pictures of pages, or whose fonts don't say which letters they show, is read by text recognition (OCR) instead of being refused.
- **Tesseract is built into PyMuPDF,** so no program is installed. It needs one file, `eng.traineddata`, in `uploads.pdf.ocr_data`. Without it a scan is refused with the reason, as before
  (`reads_pictures`, a declared capability).
- **On the server, in a process of its own** with low priority (`pdf/pictures.py`): it takes seconds a page, and PyMuPDF lets nothing else in its process run meanwhile. The worker isn't
  involved, so no contract change.
- **The book is on the shelf at once** and gets its chapters when it is read (`apps/server/scan_desk.py`). Its page says "Reading the scan: page 3 of 12". No migration: an upload without
  chapters that is still `pending` is one to read. A restart starts the unfinished one over. One that failed is tried again when the file is added again.
- **Only the asked pages** are recognized (D40).
- **Two mends** (`pdf/recognized.py`), the first from the PDF Reader: "words" seen in drawings are dropped, by how few of them are words; and glued words are parted ("ofthe", "asa").

**Which data:** the small set (tessdata_fast, 4 MB) read two pages as well as the two larger ones, at 4.6 s a page against 9.5 and 12.8 s. 300 dpi; 200 misread more, 400 no less.

**Checked** on Port's scanned chapter (12 pages, 46 s in the cloud) and on a paper with engravings and maps (25 pages, recognized from its pictures): nearly all of the noise is gone and captions and
"(see fig. 2)." stay. **Tests:** `test_recognized.py`, `tests/compat/test_scans.py`, `tests/web/test_uploads.py`.

**Limits:** English only. Words are misread now and then, mostly in titles over decoration; D39 is there for those. A page that starts in the middle of a paragraph sometimes makes a new one, which is heard as a
short pause. A PDF with only some scanned pages is read without those. Raised note numbers are recognized as part of the
word before them and are heard with it.

**Live since 2026-12-31, 10:40 AM Central:** 4.2 s a page on Alan's server, with 250 MB of memory.

**A lone "1" went missing (found while testing on the server, fixed the same day):** "there were 1 lanterns" lost its number, 6 times out of 6. OCR
guesses a word's size from its width, so a narrow "1" was 6.6 points beside words of 9 to 10 and was left out as a note number. The words of a recognized
line now all get the line's size (`even_sizes`). After it, all 132 numbers of a made-up scan in four sizes came through. In the two real scans, that
rule had hit 10 numbers and none of them was a note number; nothing else in their text changed.

**What the queue said (Port, same day):** the first real scan (11 pages, read in a minute) was finished, but the queue said "Waiting for chapters", its words for a novel that waits for the site. Files
now say "Finished", a scan says how far it is, and novels "Waiting for new chapters". The shelf didn't know either that a book was a scan: it said "Getting chapters".
It also said so until the page was loaded again. Now the shelf asks every 15 s (5 s while a book has no chapters) as long as a book isn't finished, and changes only the lines under the covers.

### D42 (2026-12-31): A queue for long novels

**Asked by Alan, through Port:** he lines up whole novels but listens to several at different speeds. He wants about ten chapters of each made, and the book then out of the way without being
queued again. 39 paused books (68,700 chapters) filled the queue. He paused them instead of removing them because the first app deleted fetched chapters on removal. This one doesn't: removing
and adding back a made-up book of 45 chapters in every status left all rows, statuses and files as they were.

**Chosen by Port:** a book keeps a number of chapters ready ahead of each listener and tops itself up as they listen. Rejected: only making a batch when asked (one has to remember to), and taking
turns between books (still makes everything).

**Step 1, folding (no server change):** the list holds only books with something to do. Those with nothing to do and the paused ones are two closed folds under it, with "Continue" and "Remove".
- A book without chapters yet counts as busy while they are being fetched or read, and as having nothing to do if that failed.
- Moving a book sends only the listed ones, which go first, so paused books end up behind them on the server too.
- Folds stay open while the screen updates. From the keyboard, pausing a book lands on the fold it went into.

**Tests:** `tests/web/test_queue.py`.

**Step 2, chapters ahead (migration 0009):** a plan per person and book (`ready_ahead`) says how many chapters to keep ready (10, 25, 50 or the whole book; `queue.ready_ahead`, 25) and holds the
stretch being made now. When half of it is used up the stretch moves on, so chapters come in batches. Jobs outside every stretch stay pending: nothing is queued again.
- **Order:** a single chapter somebody asked for (try again, narrate again), then everybody's next chapters, then the rest of whole books, each from the top of the queue down.
- **Voices:** a stretch is narrated only in the voice its listener hears. The translation is shared.
- **Trying one chapter again** of a book that isn't on one's shelf doesn't put it there, and makes only that chapter.
- **Defaults:** web novels 25 ahead, files whole. A book without any plan is made to the end as before, so the migration changes nothing by itself. A paused book stays paused until somebody
  presses "Continue", which makes 25 chapters, not all of it.
- **Pausing** is personal while somebody else is listening, otherwise the book's. Whoever starts on a book made for others gets a plan too, or they would run out where the others stopped.
- **Privacy:** the queue says only that a book is made "for another listener", never who or where they are.
- **In the app:** "Chapters ready ahead" in a book's menu (it replaces "Add to the queue"), and "25 more" in the queue for a book that rests.

**Measured** on a made-up database (39 novels, 124,800 chapters, 68,640 waiting, 78 plans, in the cloud): a worker's question takes 1 to 2 ms when everything rests. Without plans it is as before (about
50 ms for narration, both versions). What the plans add to the queue page is 0.15 to 0.25 s for all 39 books.
**Tried on a copy of the real library** on Alan's server (126 books, 130,962 chapters, 33 paused): the first 300 translation jobs come in the same order as before; the migration takes 5.5 s and changes no
count; with all 33 paused books continued the queue page takes 0.33 s, and a worker's question 2 ms for translation and 41 ms for narration.
A rehearsal of the trial found one slow question before going live: with a single chapter asked for by itself in a book of 1,000, SQLite read all waiting jobs once for each chapter, about a second a
time. The query now names its index (0.7 ms), and a test counts its steps.

**Tests:** `tests/compat/test_ahead.py` (Alan's story from start to end, two listeners, two voices), `tests/unit/core/test_ahead.py`, and a random comparison of the SQL with the core rule in
`test_lease_candidates.py`; also with SQLite 3.45.1, the server's version.

**Limits:** the first app's pause and resume know nothing of plans: resuming there a book nobody chose anything for makes all of it. A failed chapter isn't tried again by itself and leaves a gap in the
stretch. Getting chapters from the site still fetches all that were asked for; only translation and narration wait.

### D43 (2026-12-31): Paragraphs the site cut in two

**Question (Port):** why did 101 chapters in four finished books fail? 97 of them had their translation refused three times (88 in one book, 7 in another). The other four: one empty chapter that failed in
narration, and three old errors from before the cutover.

**Cause:** in 69 of the 97 the site's page has a paragraph cut in two in the middle of a sentence (it is so in the page itself, not made by the scraper). The model translates the whole sentence under the first number and
the next paragraph under the second, so text lands under the wrong number or twice. The checks were right to refuse it. Raising their limits would only have let it through.
A slip that is short enough passes them: see the control chapters in [PERF_LOG](PERF_LOG.md#2026-12-31-chapters-with-cut-paragraphs-d43).

**What changed, all on the server's side of the lease (no new message version, no migration):**
- `core/stages/rejoin.py`: cut paragraphs become one block before translating, under the first piece's id, in every layer. The pieces as fetched stay in the document's `meta["joined"]`. The lease and its result each work
  it out from the stored text, so joining has to be stable (checked on 9,906 chapters). Paragraphs somebody corrected by hand are never joined. `translate_stage.rejoin_cut_paragraphs: false` turns it off.
- `core/stages/source_text.py`: the sites' ads and page navigation (`translate_stage.source_junk`) are left out of what the model is given. The stored source keeps them.
- The gate compares the translation with the text the model was given, translate-stage rules included. Before, a rule that took out an ad made the English "too short".
- Two false alarms: a run of dots no longer counts as length, and neighbours whose Chinese repeats itself may repeat in English.

**Rejected:** joining whenever a full stop is missing. Authors forget them, and of 60 such joins 27 were wrong. The rule now wants more signs, and leaves paragraphs apart when in doubt.

**Limits:** outside the chapters that are cut a lot, about a third of the joins are still wrong (20 of 61). What that does is merge two neighbouring paragraphs. A site notice between two halves keeps them
apart (8 chapters). Chapters already translated are not touched: 555 finished ones have a cut.

### D44 (2026-12-31): Tags in the catalog

**Asked by Alan, through Port:** "the catalog should have tags on it so you can sort it", meaning the tags he built into the first app (8581e64, 246cbbb). There the library was the list of all books, and its filter window took
tags to include or exclude, and an order (date added or last played, newest or oldest first).

**Nothing was lost:** the import put the old shared tags on his library entries. The new catalog didn't show tags and knew one order; the shelf could show one tag at a time and not leave one out. In the backup of
2026-12-12 all 125 books were tagged "chinese" and 4 also "cultivation", so leaving a tag out matters as much as asking for it.

**Now:** the catalog shows the caller's tags on each book and as a row of buttons. One tap: only books with the tag; a second: only books without it; a third: it doesn't matter. Several combine. The order is by title, last
played, newest, oldest or longest. The choice stays while the app is open. `GET /api/v2/catalog` has `tag`, `without` and `sort`; `GET /api/v2/catalog/tags` is new. No migration.

**Kept:** tags are personal (decision 7, D12). In the first app everybody saw the same ones.

**Looked at and left out:** genres from the novel sites (funs.me and piaotia.com name one on the book page). Nobody asked for them, and they need a migration.

**Tests:** `tests/compat/test_catalog_tags.py`, `tests/web/test_catalog.py`, with SQLite 3.45.1.

### D45 (2026-12-31): The book page on phones

**Asked by Alan, through Port:** the title no longer opens the book's own site, which he used as a bookmark for books from sites the scraper doesn't support yet. And everything was behind the
three dots, with the bar beside them empty.

**What changed:**
- The title is a link to the address the book was added with (`added_url`, as in the old app), with a small arrow. `/api/v2/works/{id}` now gives it as `sources[].page_url`; it is null for files, whose title stays plain
  text. Only http and https addresses become links, and the site isn't told where it was opened from.
- A book whose chapters couldn't be fetched has nothing to play, so its big button is "Open original site" instead of "Start".
- The original, untranslated title is under the English one, where there is one (asked by Alan too). A tap copies it.
- **Most original titles were missing:** the trial on a copy of the live library found one for only 11 of the 122 web novels, since the first app kept just the English title. They are on the books' own sites, so the
  lookup of D28 now also asks for them: once per book after a server start, when no chapters wait. Only a Chinese title is taken, so the title of an error page isn't. A typed title stays.
- The bar has Notes, Tags, Voice and Get more, each an icon with its word. Word fixes takes the place of one that a book doesn't have (a file has no more chapters to get). The menu still has everything: from 1320 px the
  bar is in a narrow column without room for the buttons.

**Limits:** which four are in the bar is a guess, not yet confirmed by Alan. Links from unknown sites couldn't be added here; D46 changes that.

**Tests:** `tests/web/test_book.py` (sizes 320 to 1440 px), `tests/compat/test_api_v2.py`, `test_uploads.py`, `test_acquire_pool.py`.

### D46 (2026-12-31): Bookmarks

**Asked by Port:** the Add screen refused links to sites the scraper doesn't know (D22). Instead of refusing, keep the link on the shelf, say that it isn't queued, and let people retry one or many later, in case the site
gets support.

**What changed:**
- Such a link says "... isn't supported yet, so this will be placed on your shelf as a bookmark and not queued", with room for a title. Without one the address is shown. The server doesn't look at the page: it would be
  fetching any address somebody types, from inside the home network.
- The bottom of the shelf has a folded "Bookmarks" list: a title that opens the original page, and boxes to retry or remove several at once. When a site is supported by now, the list says so; nothing is queued until somebody
  retries. The shelf's search finds bookmarks too.
- A retry asks for all chapters as adding the book would (so 25 are made ahead, D42). A site that still can't be read is named as such, and nothing changes.
- A book from a known site whose fetch failed stays among the books, and its page has the same "Retry".
- `POST /api/v2/bookmarks`, `POST /api/v2/library/retry`, and `bookmark` on library entries.

**How a bookmark is told apart:** it is worked out, not stored (no migration): a web work without chapters, in state `failed`, whose site isn't configured or was never asked for it. New ones are stored in that state too, which is
how the first app left its own. In the copy of the library from 2026-12-13 (122 books) that is exactly one: "You Contract Ants?" from 69shuba.tw.

**Choices:**
- Bookmarks are works, so their tags and notes stay when they become books. They are left out of the catalog, as nobody else can play them. Two people keeping one link share the work, and each has it on their own shelf.
- The address keeps its query (`novel.php?id=12`): a work's usual identity drops it, which would make one book of every novel on such a site. On a retry the usual identity is added, unless the address has a query. If somebody added the book itself
  meanwhile, that one takes the bookmark's place on the shelf, with its tags (notes stay with the hidden bookmark).

**Limits:** no real site has gone from unsupported to supported yet, so that step is tested with a made-up one. Adding a book the usual way still drops the query, so support for a site that names its novels there has to settle their
identity first.

**Tests:** `tests/compat/test_bookmarks.py`, `tests/web/test_bookmarks.py` (320, 390 and 1440 px).

### D47 (2027-01-01): Catalog tags, and personal tags

**Decided by Port:** the catalog is filtered by tags as in Plex or a podcast catalog ("only X", "not Y", "X and Z together"), and people can also give books on their own shelf tags of their own.
This changes decision 7, which made every tag personal: after D44 each person could only filter by tags they had typed themselves, so Alan's "chinese" and "cultivation" did nothing for Port.

- **Catalog tags** are on the work (`work_tags`), so everybody who can see it sees them, and anybody can change them, like replacement rules. `PATCH /api/v2/works/{id}/tags` adds and removes instead of replacing, so two
  people at once don't undo each other. A private book's tags are as private as the book.
- **Personal tags** stay on the library entry (`entry_tags`) and are shown to nobody else.
- **Filters** in the catalog and on the shelf take both. A tag that is both counts a book once.
- **Migration 0010** moves the first app's tag words from the entries of the user the import gave them to (`tags_owner`) to the works, on books tagged since as well. Words made up later, other people's tags and
  private books stay as they were. The previous version would run on the migrated database, but without these tags, so going back means the backup.
- **The first app's API** shows and changes catalog tags: it had one set for everybody, and no longer needs to borrow somebody's entries for it (bug 13).

**In the app:** "Tags" on a book has two parts, "In the catalog" and "Only yours". The catalog shows both on each book.

**Tests:** `tests/compat/test_catalog_tags.py`, `tests/web/test_book.py`, `tests/web/test_catalog.py`, with SQLite 3.45.1.

### D48 (2027-01-01): Tags a book gets by itself

**Asked by Port:** fill in the sites' genres as English catalog tags, and give every book a tag for the type of work it is, assigned automatically ("pdf, mobi, epub, light novel").

- **Kind:** "pdf", "epub" or "mobi" for files, "light novel" for books from the web. New books get it when they are added, and migration 0011 gives it to those that are there.
- **Genre:** from the book page that already gives title and cover, behind a new capability `has_genres` (funs.me and piaotia.com). Books without one are asked about after a server start, one at a time,
  when no chapters wait, as for covers (D28). ttkan.co and ixdzs8.com turned the cloud container away, so how they write a genre is not known, and they don't declare it.
- **A shelf of two things is one tag.** In 45 of funs.me's book pages (2027-01-01) there are seven genres, and most name two: 都市言情 (17 of the 45) holds city life and romance. Giving such a book both
  "urban" and "romance" would be wrong for most, so the tag says "urban & romance". A shelf nobody has put into English gives no tag and is logged.
- **They are ordinary catalog tags,** so anybody can take one off. `given_tags` remembers what a book was given, so it isn't put back.
- **Going back** to the version before needs no backup: it doesn't look at `given_tags`. The tags stay on the books.

**Changed snapshots:** the first app's API shows catalog tags too, so five of its compatibility snapshots now have "light novel" on each book, and nothing else differs.

**Rejected:** translating genres with the model (a dozen fixed words need no GPU, and would vary), and working the kind out when tags are shown (then it couldn't be taken off or changed like the others).

**Tests:** `tests/unit/core/test_given_tags.py`, `tests/unit/sources/test_work_info.py`, `tests/compat/test_catalog_tags.py`, `tests/compat/test_acquire_pool.py`, `tests/compat/test_uploads.py`, with SQLite 3.45.1.

### D49 (2027-01-01): Starting a novel at a chapter number

**Asked for (Trello: "A way to enter a chapter number to start from instead of the url", "'Skip' rather than 'Start'"):** begin at chapter N of a book, have the chapters before it listed with a way to
process them later, and be able to hide them. Until now a later start took the chapter's own link, and the chapters before it could never be added: chapters are numbered in the order they arrive.

**What changed:**
- "Add a book" asks for a chapter number. The chapters before it become ordinary sections without text: place, number, title and link. So numbers, notes and progress need no change when one of them is fetched later.
- **Which chapter is N:** the one in the site's list whose title says N, or the Nth if no title does. Lists have prologues and gaps, and some books count from 1 again in each volume, so of several it is the one nearest to place N.
- **Sites without a chapter list** (ixdzs8.com, and dxmwx.org through the first app's scraper) are followed link by link from the beginning, keeping only title and link. That reads one page per chapter, at the usual
  pause of 1.5 s: about 12 minutes for 500 chapters. A restart goes on where it was.
- **Skipped is worked out, not stored:** a section with a link, no stage record, no audio and no job. Hiding them is a setting per person.
- **Getting them** is a job in the acquire pool, one at a time between the chapters of other requests. As many as the listener keeps ready (25) come before everything else. The rest wait until somebody gets near, like
  every other chapter (D42). A chapter waiting to be fetched is `pending`; `core/legacy/status.py` and its SQL twin have that rule now.
- For somebody who hasn't begun, a book starts after its skipped chapters: the page opens there, Start plays there, and the 25 chapters ahead are counted from there.
- The migration (0012) adds one column, `acquire_requests.start_number`, which is empty again once the list has been read.

**Found on the way:**
- **funs.me books started at their newest chapter.** The book page names the newest one above the list, and the first link was taken for chapter 1 (checked on the live site: book 1978 began at chapter 2162). Fixed.
- A request that began at a chapter's own link ended early when the site failed in between: on the retry that chapter was known already, which ends a run. Now it goes on after the last one.
- piaotia.com's list can be read from the book page and from a chapter too.

**Limits:** books that were started at a later chapter before this keep that start, since putting chapters in front would renumber those there are. A start number on a book that has chapters already is ignored. Only
funs.me and piaotia.com were checked live; ttkan.co, ixdzs8.com and dxmwx.org turn the cloud container away. The titles of skipped chapters stay in Chinese until they are made.

**Found in review, fixed the same night:** chapters asked for later didn't count as work to do, so the queue called the book resting and the shelf called it ready (`status_counts` has `fetching` now). A start past the end of a book on
a site without a list left nothing to translate. Playing from a list with the skipped ones hidden used places that change when some are fetched. dxmwx.org had lost its chapter list, and now gives all of it with titles.

**Tests:** `tests/compat/test_skipped.py`, `tests/unit/sources/test_chapter_lists.py`, `tests/web/test_skipped.py`, `tests/unit/persistence/test_status_sql.py`, with SQLite 3.45.1.

### D50 (2027-01-01): Stop points for authors' notes

**Asked for (Trello: "Stop points for translation"):** authors end chapters with notes, usually after "-----" or starting with "(ps:". Stop translating there, with a list like the word fixes but with one box, and do it before the
translation, "so we can see if anything critical is missing when comparing to the raw text".

**Looked at first:** 8,885 chapters of the development copy (funs.me and piaotia.com, not production).

| Paragraph starts with | In all | More than half of the chapter still to come | The rest |
|---|---|---|---|
| a line of dashes | 108 | 95, dividers near the top | 13, all authors' notes |
| "PS" | 71 | 13 | 58, of which 56 in the last tenth |

So a stop point that counted everywhere would have thrown away most of 95 chapters. It only counts in the second half (`translate_stage.stop_points_after: 0.5`).

**What changed:**
- "Stop points" is the third kind in Word fixes, for one book or every book, shared like the others, with "-----", "PS:" and "(PS" to pick from. **None are set,** so nothing changes until somebody adds one.
- A paragraph has to *start* with the text. Full-width and capital letters count as the usual ones: "PS:" also finds "ＰＳ：" and "ps:". Most notes in those chapters begin "PS：" without a bracket.
- `core/stages/stop_points.py`: what follows is given to the model as empty blocks, as the sites' ads are (D43). The gate compares with the same text, so the missing rest isn't "missed". No worker change.
- **Nothing is lost:** the stored source is whole. Read along says at the end that the rest was left out and because of which stop point, and opens it in the original. Without the stop point, "Translate and narrate again" brings it back.
- Own table `stop_points` (migration 0013), not a new kind of replacement rule: a rule has a replacement and a stage, and its hash marks chapters as stale.

- A chapter that is being translated while somebody changes the stop points is judged by the ones it was handed out with (kept in the server's memory; after a restart, today's).
- Corrected paragraphs in a part that is now left out are set aside in the document (`edits_left_out`), and come back with it.

**Limits:** finished chapters stay as they are, and aren't marked as out of date. Notes at the top of a chapter, and notes that start like the story, aren't found. The half is a guess from these counts: the earliest real note among the 13 had
between 25% and 50% of the chapter's text after it.

**Tests:** `tests/unit/core/test_stop_points.py`, `tests/compat/test_stop_points.py`, `tests/web/test_notes_words.py`, `tests/web/test_read.py`, with SQLite 3.45.1.

### D51 (2027-01-01): Stories from AO3 by their link

**Asked by Port:** paste the link to a story on archiveofourown.org and it lands on the shelf like any other book. Most are in English, so most need no translation.

- **Any link into a story is the story,** from its first chapter: the link of a chapter, of a collection, or of another address of the site. Sites can now say what a link means before anything is fetched
  (`BookLink`: the book's own address, its kind, its likely language). A series or an author's page is refused in the add sheet, with words, and adds nothing.
- **The page says the language** (capability `tells_language`). English is narrated as it is, through the same gate as uploads; Chinese is translated first; any other language is refused with its name. Until the
  language is known no chapter is fetched, so nothing is sent to the wrong stage.
- **Only the story is narrated:** no summaries and no author's notes, neither before nor after a chapter. Paragraphs are read from the HTML (`sources/prose.py`), since words in italics would otherwise each be a line.
- **A chapter longer than `uploads.max_chapter_chars` is cut into parts,** as in files, because one chapter is one audio file and stories of one very long chapter are common there. This holds for every site.
- **Stories that can't be had** (only for people with an account, not revealed yet, deleted, another language) fail at once instead of after three tries, and the book's page says why (`problem`). Retry asks again.
  A refusal is a failed request without a failed attempt, so this needs no migration.

**Being a good guest.** AO3's robots.txt keeps programs out of `/downloads/` and the searches, so the ready-made EPUB isn't used, although one request would do. Chapter pages are allowed: they are read one
at a time, at least 5 seconds apart (`request_delay_seconds` of the site), under this project's own user agent, and each only once. The organization behind AO3 says it limits requests to hinder large-scale
scraping and has no policy against responsible collection ([2023 statement](https://www.transformativeworks.org/ai-and-data-scraping-on-the-archive/)). When a site answers 429 or 503, or not at all, it is now left alone for as long
as it asks (at least a minute, twice as long each time without a page, an hour at most), other books go on meanwhile, and the book's page says so. It is given up after twelve rests in a row, about seven hours.
The rest holds for every book of that site, and a cover the site is too busy for doesn't hold up the chapters. Before,
three quick tries were used up within seconds. This holds for every site fetched without a browser.

**Tried on real stories (2027-01-01), slowly. AO3 doesn't always let programs in:**

- From the cloud container, AO3 sorted the app among the robots, whose servers were "currently overloaded": the first few requests got 429, later ones got through after the rests. What came through was read
  correctly: title, author, language, chapter list, chapters, and refusals
  for a Spanish story and a link without a story. A story for people with an account wasn't seen on the real site.
- From Port's home connection (Windows, Python 3.11), four of four requests got 403 from Cloudflare. A 403 isn't tried again:
  the book's page says to download the story as an EPUB on AO3 and add the file, which needs none of this.
- From Alan's server, one request (the story's main link, the server's own Python, the same user agent) got 200 after one redirect, with the story's text in it. **So AO3 lets the server in**, though one request doesn't show that it always
  will, or for many chapters in a row.
- Not done: another user agent, or the headless browser that other sites use (`use_browser`). Getting past a door that AO3 closes to programs is for Port to decide, not a default.

**Also changed:** "Check for new chapters" asks the site's adapter instead of the first app's scraper, which doesn't know AO3.

**Private at first (decided by Port, 2027-01-01):** a story is seen only by whoever added it, like a file, and the add sheet has the same "Share to the catalog" box. Later it is in the book's menu. Sites say what they have (`kind`), and
`default_visibility` decides from that; web novels still go to the catalog, and get no box.

- **Two people, one story:** whoever adds a story that somebody else has privately gets a book of their own, as with files (`names_for`), and nothing tells them about the other one. Before, a link always led to the book that was there, so
  the second person would have had one on their shelf that they can't open. The price is that such a story is fetched and narrated twice. Once one is shared, others who add the link get that one.
- **A bookmark that becomes a story** becomes private too, unless somebody else has it on their shelf or added it.

**With D49 and D52 (merged the same day):** a story can start at a chapter number, and its chapter titles are read aloud, as for other web books. A skipped chapter that is fetched later isn't cut into parts when it is very long, because its
place in the list is taken. While a site is busy, skipped chapters of every site wait, and none of their attempts is used up.

**Defaults nobody has confirmed:** stories are tagged "fan fiction"; fandoms and ratings don't become tags; 25 chapters are kept ready.

**The first story on the live server (2027-01-01)** waited from 3:47 to 3:51 PM for AO3: it was busy or didn't answer, so the app rested a minute, then two. Which of the two isn't known, because the server's log only keeps warnings and a
rest was logged as less; it is a warning now, with the reason. Only the book's page said that the site was busy. The shelf said "Getting chapters" and the queue "Waiting, no chapters yet", which looks like hanging. Both say
"Waiting, the site is busy" now (`problem` is in `/library` and `/queue` too), and the shelf shows a title and a cover as soon as they come.

**Not built:** signing in, whole series at once, noticing that an author rewrote a chapter.

**To switch it on,** the server's own config needs the `archiveofourown.org` entry from `config.yaml.example`. Without it nothing changes.

**Tests:** `tests/unit/sources/test_ao3.py`, `tests/unit/sources/test_pace.py`, `tests/compat/test_ao3.py`, on made-up pages with the site's markup.

### D52 (2027-01-01): The chapter's number and title read aloud

**Asked for (Trello: "Read chapter number + title"):** say the chapter's number and name at the start of the recording; the number alone would do.

**Looked at first** (development copy): of 2,620 translated chapters of two long books, 86 begin with "Chapter N" in the text already, and in 4 of the 8 looked at the words differ from the stored title ("Chapter 217: Si Shengnv" and "Chapter 217:
Illegitimate Daughter"). So the number decides whether the text has it, not the words. Many old chapters are called "Untitled".

**What changed:**
- `core/stages/heading.py` decides what is said: "Chapter 596: The Big Dipper."; the number alone if there is no usable English title; the title alone if it has no number of its own, because the place in the list is pushed on by notices;
  nothing if the text begins with it.
- The server puts it in front of the sentences it hands to the narrator, as a block called `title`. **No change to the worker or the contract.** It goes through the same pronunciation fixes and the same check as the text; if it fails, the
  chapter is narrated without it.
- It isn't stored with the text, so blocks, read-along and corrections don't know about it. `read_along` and `same_place` (changing voices keeps the place) leave it out when they compare.
- English titles used to be made *after* their chapter, so the narration could start without one. A leased chapter's title is now first in line, and is handed out before the chapter.
- `tts.say_titles` (default on) turns it off. It is part of the lease's config hash.

**Heard with the real voice** (Bella, on the worker's PC): names, numbers and "(Part 2)" read well. The splitter for sentences cut a title after "vs.", and the voice then said "viz"; given whole it says "versus", so a title is one
sentence whatever is in it. Four-digit numbers are read like years (1205 is "twelve oh five"): open, asked. The pause after the title is about 1.7 s.

**Limits:** finished chapters aren't redone; "Narrate again" adds it. Changing a title later doesn't redo the audio. If the title comes back later than its chapter, or can't be translated, only the number is said. Files people add are left
alone: their headings are in the text.

**Tests:** `tests/unit/core/test_heading.py`, `test_read_along.py`, `test_same_place.py`, `tests/compat/test_titles.py` (from the titles lease to the narration's sentences), with SQLite 3.45.1.

### D53 (2027-01-01): The glossary

**Asked for:** names and terms should be translated the same way every time ("Nascent Soul", not "Core Formation"; "Master Feng", not "Master Wind"), and the places where the token block forced a guess should be
listed, to find the terms that need it. How it was measured is in [PERF_LOG](PERF_LOG.md#2027-01-01-pinned-translations-and-the-words-the-block-forces-p2-d53).

- **A glossary entry is a translation fix.** The rules that were already there (shared, per book or for every book) cover it, so there is no second list to keep. A fix from Chinese to English is now *shown to the model* as
  `元婴 = Nascent Soul` above the paragraphs, instead of being written into the Chinese. English inside the prompt is something the repetition penalty (1.15) pushes the model away from, so a name that was swapped in came out
  bent ("Towu"). Fixes that delete words or swap Chinese for Chinese still change the text, but not inside a longer term. Only the terms in the paragraphs being sent are listed.
- **Both scripts are one entry:** 檮杌 and 梼杌 match each other. A book's own entry wins over one for every book.
- **Checked afterwards:** a paragraph that came back without its term is asked for once more, and the new answer is kept only if it has the term and passes the same checks. A term that is still missing doesn't fail the chapter: "he" is
  often right.
- **Guessed words:** the worker asks vLLM for the two likeliest tokens at each step. Where the likeliest was Chinese and something else was written, the word, its surroundings and the English are kept (`term_guesses`), replaced when
  the chapter is translated again. The book's Word fixes screen lists them, most frequent first, with "Fix it" and "Not needed" (`hidden_guesses`).
- **An engine declares it** (`reports_forced_choices`), and `translation.log_guesses: false` turns it off.
- **Messages:** `/internal/v1` got optional fields only, so its version stays. A worker from before gets the terms swapped into the text as until now, and a server from before ignores the guesses.
- **Migration 0014** adds the two tables and the first entries, each only where no rule for that word exists, for the book or for every book: 元婴 = Nascent Soul and 梼杌 = Taowu for every book; 张逸风 = Zhang Yifeng, 张大师 = Master Zhang and 风大师 = Master Feng
  for "Reborn Urban Immortal Emperor". 风大师 is not for every book, because elsewhere it can be part of another name.

**Consequences:** finished chapters stay as they are until somebody chooses "Translate and narrate again". The first app's API marks them `translation_stale`, as after any new rule (five compatibility snapshots; the new app doesn't show it).

**Rejected:** a table of its own for the glossary (two places to fix one word), logging from the token-block plugin (the log probabilities give the same without touching the plugin), and adding guesses to the glossary automatically (the model's
guess is what is in doubt).

**Limits:** the server can't turn traditional characters into simplified ones (only the worker has OpenCC). So the worker sends a guess in both, and a fix in one script that deletes part of a term written in the other still changes it.
The matching is by characters, so a short term can match inside a longer word; the longest entry is listed with it. A guess is reported as the piece of Chinese the model was about to write, which is not always the whole word.

**Tests:** `tests/unit/core/test_glossary.py`, `tests/unit/translation/test_forced_choices.py`, `tests/compat/test_glossary.py`, `tests/web/test_notes_words.py`.

### D54 (2027-01-01): The chapter you are on

**Asked for (Trello: "Show read count on main screen"; Port):** the shelf should say which chapter somebody is on, "430 of 500" and not "30 of 100" for a novel added from chapter 400, and nobody should take it for the number of chapters
that are finished processing.

**Looked at first** (development copy of 2026-12-12: 121 books, 130,870 chapters): chapters are numbered in the order they arrive. Two books were added by the link of a later chapter, and begin with "chapter 426" and "chapter 431" as
number 1. So the shelf, the chapter list and the player all said 30 for chapter 455. Books started with a chapter number (D49) are right already, because the skipped ones are listed.

**What changed:**
- `core/numbering.py`: what the first of a book's titles says, less its stored number, is added to every number that is shown: shelf, book page, chapter list, "Jump to", menus, notes, player. It is worked out when asked, not stored, so the two
  books are right at once and there is no migration. Never less than 0, and 0 if one of the first five chapters says a smaller number (some books have their newest chapter first).
- **The stored number stays** what notes, read marks and the routes go by. /api/v2 has `shown_number` beside `number`, and `number_offset` and `last_number` for the book. Skipped chapters are asked for by the number shown.
- **"of 500" is the last chapter's number,** no longer how many chapters there are. So books whose site skips numbers have a total again.
- **Words:** "Chapter 430 of 500" on the shelf instead of "430 of 500", "You’re on chapter 430 of 500. 60 chapters ready to play." on the book page. Counts of finished chapters always say "ready".
- **Without usable numbers** the place in the list counts, as the chapter list shows it: files, and titles that say no number. A book of one chapter says "Started". Only some chapters of a file keep the numbers of the whole (D40).

**Limit, and open:** inside a long book the number still drifts from the titles, because notices and double chapters count too. Of 120,221 chapters whose title says a number, 53,225 (44%) agree, 33,196 are off by 1 to 5, and 17,131 (14%)
by more than 20; that includes the two books above, which this fixes to within a few. The shelf, the list and the player agree with each other, but the title read aloud (D52) can say another number. Showing each title's own number would fix that, but the list
would no longer count up in books that begin at 1 again in each volume, and "Jump to" relies on it.

**Tests:** `tests/unit/core/test_numbering.py`, `tests/compat/test_numbering.py`, `tests/web/test_shelf.py`, `tests/web/test_book.py`.

### D55 (2027-01-01): Chapter numbers as the titles say them

**Asked by Port:** inside long books the app's number drifted from the one in the title (D54, "Limit"). It should be the title's.

**What is shown now** (`core/numbering.py`), on the shelf, the book page, the chapter list, "Jump to", notes and the player:

| In the book | Shown |
|---|---|
| a title that says a number, in Chinese or as "Chapter 12" | that number |
| a notice, a prologue, an afterword | no number, only its title; the shelf keeps the number of the chapter before |
| one chapter in two parts | the same number twice |
| a chapter without a title, where a number is missing | the missing number |
| a slip: 113, 1140, 115, or 10 to 20 between 1109 and 1121 | what it must have been: 114, 1110 to 1120; the title stays as it is |
| an author who steps back (2940, 2921, 2922) or jumps ahead and goes on from there | as the author has it |
| a new volume, or side stories at the end, that begin at 1 again | counted on: chapter 1 after 3,065 is 3,066, and its title still says "Chapter 1" |
| no more than half of the titles say a number | the place in the list, as before |

**Stored numbers stay** what notes, read marks and the routes go by, and listening positions are kept by chapter, so nothing moves to another chapter. Nothing new is stored: the numbers are worked out from the titles, and kept in
memory until a chapter of the book is added, removed or retitled. No migration.

**Counting on in a new volume** is the one real choice. Showing the title's own number there would give "Chapter 5 of 364" in the middle of a book of 1,315, and "Jump to" two chapters 5.

**Jump to** asks the server now (`/works/{id}/place`), since numbers don't always go up. `/works/{id}/names` tells the notes what to call their chapters. `numbered` beside `shown_number` is false for a chapter without one. D54's
`number_offset` is gone. Skipped chapters are asked for by section, or by a range of shown numbers.

**Measured** with `scripts/check_numbers.py` on the development copy of 2026-12-12 (121 books, 130,870 chapters; 120,221 of them with a number in the title). Shown and title are the same for 118,945 (98.9%), up from 53,225 (44.3%).
Most of the rest are slips in the titles and volumes that count on; 40 titles say a number and get none. 109 of the 116 saved places are in chapters with a number in the title, and all 109 show it; 22 places show another number than
the stored one. Working the whole library out takes 0.6 s the first time and 0.06 s after that.

**Dead ends:** mending every run of numbers that "comes back" later changed 484 right ones in four books, because a gap further on can make up for a step back by chance. Now only large steps back (15 or more) that come back within 40
chapters are mended. And remembering the answer by the length of the titles missed 第123章 becoming 第124章; now all titles are compared.

**Found on the way:** 一千零二一 (1021, without its 十) was read as 1001 and 一千一零零 as 1000, also in the English titles. Such numbers are read right from now on; titles that were made before stay.

**Limits:** the title read aloud (D52) keeps the title's own number, also where that is a slip. In a file, chapters are counted by their headings too, so "chapters 3-5" when adding a part still means the third to fifth in the list shown there.

**Tests:** `tests/unit/core/test_numbering.py`, `tests/compat/test_numbering.py`, `tests/web/test_book.py`, `tests/web/test_uploads.py`.

### D56 (2027-01-02): Taking out what is no chapter

**Asked for by Alan, decided by Port:** authors post notes as chapters of their own ("no update today", "please vote"). Alan wants to remove them. It should only be for the person who removes them.

**What changed:**
- A chapter's menu has "Remove this chapter" and "Remove several chapters" (tick them in the list), with Undo. "2 chapters removed, Show" above the list puts them back.
- **Nothing is deleted.** A new table, `section_choices` (migration 0015, empty at first), says per library entry which chapters somebody removed. The chapter stays where it is, so asking the site for new chapters can't bring it back, and
  notes and read marks stay attached.
- **Left out for that person:** chapter list, "Jump to", playback, and the counts on the shelf and the book page. The other chapters keep their numbers (D55); removing one that has a number of its own leaves a gap, as on the site.
- **Not made if nobody wants it:** a job is not handed out while everybody with the book on their shelf has removed its chapter. That is asked at each lease and not stored, so putting it back, or another person adding the book, is enough. The
  rest of an uploaded book doesn't wait for a removed first chapter.
- **In the player:** if the chapter that plays is removed, the next one follows. A saved place in a removed chapter resumes at the start of the next one.
- **Suggestions** (`core/author_notes.py`): "3 chapters may be author's notes". Never removed by themselves, since prologues have no number either. A chapter needs two of three signs: no number in its title where most titles say one, a title
  like a notice, and much shorter than the book's usual chapter (under 35%, or 50% if the title is telling too). Once decided about, a chapter isn't suggested to that person again.

**Measured** on the development copy of December (121 books, 130,875 chapters): 109 chapters are suggested, 102 of them without any title. Source text was at hand for two books: all 5 suggestions there are notes (calls for votes, a competition),
and none of the 8 untitled chapters of normal length with audio was suggested. The other 104 were only judged by title and length; some may be chapters whose text is missing. Each sign alone is no good: "apologize" is in
dozens of real titles, and hundreds of untitled chapters are real. Going through a book of 6,300 chapters takes 90 ms. Leases and the shelf's counts are as fast as before (2 ms; 0.9 s for 122 books, unchanged within the noise).

**Limits:** for chapters fetched by the old app and not narrated yet, no length is known, so an untitled note is only suggested after it is narrated: in one of the two books, 5 untitled notes were missed for that reason. The list of chapters
in the first app (`pwa/`) still shows removed ones. A chapter already being narrated when it is removed is finished.

**Tests:** `tests/unit/core/test_author_notes.py`, `tests/unit/persistence/test_lease_candidates.py`, `tests/compat/test_removed.py`, `tests/web/test_removed.py`.

### D57 (2027-01-02): Voices made in the workbench

**Asked by Port:** none of Kokoro's voices is right, so narrators should be mixed in CALVIN's voice workbench and used here. Port approved the packages for the effects, the database table, and copying from the workbench, with ports and
adapters kept in mind.

**How it is used:** save a voice in the workbench, run `scripts\voices.bat add <name>` on the worker's PC, and choose it under You. It is there for everybody, like a word fix. Adding a changed voice again makes a new version: started books keep
the old one, marked "(earlier version)" in their Voice menu, where the new one can be asked for.

**What changed:**
- **The recipe** (`VoicePreset`) can hold borrowed rhythm (`delivery`), `pauses`, a `pronunciation` and effects (`post`, which had been there and was ignored without a word). What a preset doesn't use is left out of its hash, so the voices from
  before keep theirs and no finished audio is made again. A test pins two of those hashes.
- **Who does what:** `KokoroEngine` mixes, borrows rhythm and knows both pronunciations. A new port, `VoiceEffects`, has one adapter, `adapters/voice_effects/`: the workbench's effects, copied, and the reader of its files. `Performer` in the worker puts
  the two together and is itself a TTS engine, so the rest of the worker didn't change.
- **Only a worker that can narrate a voice gets it.** The worker says what it can do (`voice_features`), and the server leaves out chapters in voices that need more (`VoicePreset.needs`) and logs which voice waits for what. An older worker would have
  dropped the settings it doesn't know and narrated in another voice. Effects whose packages don't load count as missing.
- **Messages:** `/internal/v1` got optional fields and `/internal/v1/voices`, so its version stays. **Migration 0016** adds the table `voices`, empty.
- **Adding** records the sample first, which also shows that the machine can make the voice. The server refuses a voice without one. Each version has its own sample file.
- **Removing** hides a voice. Books narrated in it keep it, and it is refused while it is somebody's chosen voice.

**Not taken over, and said so by the command:** pronunciations (word fixes do that), settings newer than this copy, and a pitch effect whose sliders are all at zero, which would only cost time. The workbench's loudness stage is left out because sentence by sentence
it makes a whisper as loud as a shout; chapters are levelled as a whole.

**The two postponed fixes:**
- **British voices read British English** (the open point of D20). A mix follows its first voice, as in the workbench. British narrations from before stay as they are, as an earlier version.
- **Grades** are those in Kokoro's VOICES.md: seven male voices had others (Adam A instead of F+). Eric, Liam and Santa were missing. The list lives in `adapters/tts/kokoro_voices.py` now, not in `app/`.

**Does it sound the same?** Yes. On the worker's PC (CPU, Kokoro 0.9.4), six voices with three sentences each came out identical in both programs (-120 dB, the lowest the comparison
shows, and equal lengths), and so did each of the five effects alone. The first run said "not the same" (-15 to -23 dB, +4 dB with every effect), because Kokoro adds random noise to everything it says: the workbench
differs from itself by about as much. So both programs now get the same noise in the comparison. In use, two recordings of one sentence are never equal, here or there.

**Rejected:** importing the workbench's code from CALVIN (neither project should need the other), effects on the whole chapter at once (WORLD needs about a gigabyte for ten minutes, and sentence times would have to be worked out again), and listing the 26 voices for
other languages (they can be mixed in the workbench and added; Port wanted them after all, D58).

**Limits:** the pitch effect works sentence by sentence, so "flatten" pulls each sentence to its own middle pitch, not to one for the whole text. A difference is only heard in the workbench when several sentences are played at once. Even phrasing keeps this app's
longer pause between paragraphs. The pitch effect is the only slow one: 20 times as fast as the speech it works on in one thread and 32 times in two, on the CPU of the worker's PC. The other four run at 440 times or more.

**Tests:** `tests/unit/voices/`, `tests/compat/test_added_voices.py`, `tests/web/test_voices.py`, `tests/unit/persistence/test_lease_candidates.py`; `bench/voice_match.py` with the real voices.

### D58 (2027-01-02): The voices of other languages

**Asked by Port,** after hearing all 26 read the same English passage: add every one, and group the list so that it isn't one long row of voices.

**In an English rhythm.** Each was recorded twice, as it is and with the rhythm and melody of an English voice. Port found the second more natural for most, and the app only reads English, so that is the version in the list: Heart lends hers to the women, Michael his
to the men (`ListedVoice.delivery`). A small speech recognizer misheard less too: 34 words as they are and 14 with the borrowed rhythm, over 26 readings of 51 words. That is one passage, so it says little about single voices. The Mandarin voices stay the least clear.

**In the list:** a folding section for each language, with women and men apart inside, and "Your own voices" first for those made in the workbench. The section with the person's voice is open, and its heading names it. Some names come twice or three times (Dora, Alex, Santa, Alpha), so
wherever the language isn't beside it a voice is called "Santa (Spanish)": `full_name` in the API, and in a book's Voice menu. The sections come from `language`, which the server sends, so the app knows no voice ids.

**No new kind of work for the worker:** borrowed rhythm is in the worker since D57. No migration, no contract change, and the presets of the English voices keep their hashes.

**Tests:** `tests/unit/voices/test_voices.py`, `tests/web/test_you.py`.

### D59 (2027-01-02): Importing a voice in the app

**Asked by Port:** make a voice in the workbench, press "Import voice" in the voice settings, upload the file, give it a name, and have the sample made by itself. Until now it took a command on the worker's PC.

**The file** is the JSON that the workbench's "Save as..." writes (`config/voice/presets/<name>.json` in CALVIN's folder). The workbench has no export button yet. It is read by the same code as the command's (`adapters/voice_effects/workbench.py`), now on the server, which
has no audio packages; a test keeps it that way. The file's own name and notes are ignored: notes are often those of the voice it was made from.

**The sample is a narration like any other.** The server hands the worker a render lease with the three preview sentences and the voice (`apps/server/sample_desk.py`), takes the clip from where the worker writes narrations, and moves it to where samples are. So the
contract stays as it is, and a worker that is already running can do it. It goes before chapters, because somebody is waiting and it takes seconds. Like titles, samples aren't jobs: a voice without a clip is a voice that waits for one, so nothing is lost in a restart.

**Until the sample is there** the voice is in the list and can't be chosen; the list says whether it is being recorded or what the worker is waiting for. This keeps D57's rule that a voice is only offered when a worker has shown it can make it. After three failures the
list says why. The state is worked out from the file, not stored.

**Same name:** refused, with the offer to replace the voice. That is a new version, as in D57: books keep the earlier one. Somebody who had chosen the voice gets the new version in new books at once, even if its sample were to fail. The names of Kokoro's voices are refused.

**Checked before it reaches the worker:** every voice in the recipe must be one of the 54, since Kokoro would take anything else for a file or a download, and pauses are at most ten seconds.

**Also:** a voice can be removed in the app, by anybody, as with word fixes. It is hidden, books keep it, and it is refused while it is somebody's voice.

**Rejected:** a message type of its own for samples (a contract change and a worker update, for the same result), and recording on the server (no GPU, and no room for PyTorch).

**Tests:** `tests/compat/test_import_voice.py`, `tests/web/test_import_voice.py`. With the real Kokoro on a throw-away server, a voice with every effect went from waiting to ready in 6.5 s, and its sample was the same file, byte for byte, as the command makes.

### D60 (2027-01-02): Pauses as in the workbench

**Asked by Port:** make sure that the workbench, which got new mixing options and sliders the night before, still fits what this app imports.

**Checked** on the worker's PC with the workbench's own save code (49 files: one for each control, everything on, sliders at both ends, the saved voices) and the real Kokoro: every value arrives, and the 41 controls that affect sound here came out identical (-120 dB). Only
pauses differed.

**What changed:**
- **Where a sentence ends** (`speech_prep.cut`) follows the workbench: not after "Mr." or an initial, and not before a lowercase word, so `"Stop!" she said.` is one sentence. Closing quotes stay with it. This app paused in those places in every voice, and a voice with a longer
  sentence pause made it easy to hear. One difference is meant: "I." ends a sentence here ("So do I. He left."), where the workbench takes it for an initial.
- **A pause set to 0** under separate pauses gave this app's usual pause, because 0 means "not set" in a preset. It is read as one millisecond now. That needs no new field, and so no contract change. A voice imported before with a 0 has to be imported again.

**Finished narrations** aren't made again: what they were made from hasn't changed. Their times belong to the sentences as they were cut, so read-along tries the old rule too (`cut_before_d60`) and takes the one that fits. Changing to a narration that is cut differently keeps the
place by paragraph (`same_place.py`).

**Left as it is:** around a spaced dash the workbench makes two pauses with a 0.16 s sound between them, and this app one pause. With even gaps, the workbench doesn't pause at a comma inside a closing quote, and this app does. The check for near-duplicate sentences still cuts as
before, since its thresholds were tuned that way.

**Tests:** `tests/unit/core/test_read_along.py`, `test_same_place.py`, `tests/unit/core/test_sentences.py`, `tests/unit/voices/test_voices.py`. Not listened to yet.
