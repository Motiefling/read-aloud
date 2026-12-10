# Design log

Decisions about the app and its architecture: structure, API, data model, UI, users,
deployment, scraping behavior. Speed and translation-quality work goes in
[PERF_LOG.md](PERF_LOG.md). Items are numbered D1, D2, …; resolved items are marked, never
renumbered.

## Current state

- **Architecture:** restructure into ports and adapters in progress. Phase 0 (safety net)
  is on `restructure/phase-0`; phase 1 is proposed, not started
  ([D1](#d1-2026-12-10-restructure-into-ports-and-adapters)).
- **API behavior today** is pinned by golden snapshots in `tests/characterization/`
  (58 tests, every route).

## Open items

- **D1:** phase 1 proposal awaiting Port's answers to its open questions
  ([docs/restructure/PHASE1_PROPOSAL.md](docs/restructure/PHASE1_PROPOSAL.md#11-open-questions)).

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
