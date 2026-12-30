# Phase 1 proposal: the new core

**Status:** approved by Port (all 11 open questions resolved, see section 11). Steps 1-8
are being built on `restructure/phase-1`; changes made while building are marked
"*Changed in phase 1:*" below and logged in `DESIGN_LOG.md` (D2, D3).
**Written:** 2026-12-10, on `restructure/phase-0`.
**Based on:** the settled decisions in the phase 0 handoff, the current code, the real
data in `dev-data/audiobooks.db` (a copy of the production backup, read-only queries),
and tonight's translation regression run.

How to review: the [open questions](#11-open-questions) at the end are the decisions this
needs from you, each with a recommended answer. Everything before them explains where
those answers would land.

---

## 1. The picture in one diagram

Today the API handlers talk straight to SQLite, the worker talks to Celery, Redis and the
shared drive, and the translator is welded to HF Transformers. The new core sits in the
middle and talks to everything else through **ports** (interfaces). Each box on the
outside is an **adapter**: swap it and nothing inside changes.

```mermaid
flowchart TB
    subgraph apps["4 · apps (entry points)"]
        api["API server<br/>/api (compat) · /api/v2 · /internal/v1"]
        worker["GPU worker<br/>translate pool · render pool"]
        cli["CLI tools<br/>migrate · bench · regress"]
    end
    subgraph adapters["3 · adapters (real technology)"]
        sqlite["SQLite repository"]
        files["data-dir storage"]
        srcs["sources<br/>funs.me · ttkan · dxmwx · piaotia · ixdzs8"]
        vllm["vLLM engine"]
        hf["HF engine (reference)"]
        kokoro["Kokoro TTS"]
        ts["Tailscale identity"]
        lease["queue + lease store"]
    end
    subgraph core["2 · core (rules, no technology)"]
        stages["stages<br/>acquire → normalize → translate → speech-prep → validate → render"]
        queue["queue rules<br/>priority · leases · pause"]
        lib["library rules<br/>progress · listened · notes · tags"]
        hashes["hash + staleness"]
    end
    subgraph base["1 · base (shared vocabulary)"]
        models["domain models<br/>Work · Section · Block · Sentence"]
        contracts["contracts/v1<br/>worker ↔ server messages"]
        config["config"]
    end
    apps --> adapters
    apps --> core
    adapters --> core
    adapters --> base
    core --> base
```

Arrows point the way imports go: always **down**. The core imports only base; adapters
import core (for the port definitions) and base; apps wire adapters into the core.
Adapters never import each other.

---

## 2. Folder tree

Starting from the layers in `CLAUDE.md`. One line per folder on what lives there. Files in
`app/` stay where they are until the step that replaces them (section 10); the
compatibility layer keeps importing them in the meantime.

```
readaloud/                       new package; app/ shrinks as pieces move here
  base/                          layer 1: imports nothing from the project
    models/                      Work, Section, Block, Sentence, LibraryEntry, Job, Render (dataclasses)
    ids.py                       block ids ("s0012.b0037"), work ids, hashing helpers
    config/                      settings models; one file per area (server, worker, engines, voices)
  contracts/                     layer 1: the worker <-> server messages, shared by both sides
    v1/                          frozen once released; v2 added beside it, never edited in place
  core/                          layer 2: rules only, written against ports
    ports/                       one file per port (section 3): Protocol classes, no code
    stages/                      one module per stage: acquire, normalize, translate, speech_prep,
                                 validate, render; each takes inputs + config, returns outputs
    queue/                       job states, priority order, lease rules, pause/reorder
    library/                     per-user state: progress, listened, notes, tags, settings
    staleness.py                 input/config hashes and "what needs re-running"
    validation/                  the no-CJK / no-tone-pinyin / every-block-covered checks
  adapters/                      layer 3: one module (or folder) per technology
    persistence/sqlite/          the only code that writes SQL; migrations/ holds numbered .sql files
    storage/datadir/             section JSON + audio files under data_dir
    sources/                     one module per site; shared fetch helpers in sources/_fetch.py
    translation/vllm.py          production engine
    translation/hf.py            reference engine (today's translator.py generation code)
    tts/kokoro.py                Kokoro; takes a voice preset, returns audio + segment timings
    identity/tailscale.py        reads the Tailscale-User-Login header
    queue/sqlite_leases.py       leases on the jobs table (same DB, same writer)
  apps/                          layer 4: entry points that wire adapters into the core
    server/                      FastAPI app; routes/compat/ (today's URLs), routes/v2/, routes/internal/
    worker/                      long-poll client, translate pool, render pool
    cli/                         migrate, inspect, regress wrappers
bench/                           stays an app (layer 4); imports adapters, never the reverse
tests/                           unit/ per layer, characterization/ (phase 0a), regress via bench/
pwa/                             unchanged in phase 1; the frontend redesign is its own project
```

The name `readaloud/` (instead of growing `app/`) lets old and new code live side by side
during the move without import cycles, and makes "has this piece moved yet?" visible at a
glance. Open question 1.

---

## 3. Ports and their adapters

Interface sketches as Python `Protocol`s. Types come from `base/models` and `contracts/v1`.
Each port lists the current code it replaces.

### 3.1 Source (where sections come from)

Replaces `app/pipeline/scraper.py` (`get_site_profile`, `scrape_novel`, `scrape_chapter`,
`check_for_updates`, `scrape_table_of_contents`, `scrape_cover_image`, and the ~20
`if domain == ...` branches) and the orchestration in `app/scrape_worker.py`.

```python
class Source(Protocol):
    capabilities: SourceCapabilities   # needs_browser, has_toc, paginated_chapters, has_cover
    def matches(self, url: str) -> bool
    def identify(self, url: str) -> SourceIdentity          # canonical work URL (dedup key)
    async def work_info(self, ident: SourceIdentity) -> WorkInfo            # title, author, cover URL, language
    async def list_sections(self, ident: SourceIdentity, after: SectionRef | None) -> list[SectionRef]
    async def fetch_section(self, ref: SectionRef) -> RawSection            # title + raw text + fetched_at
```

Adapters: one module per site (funs.me, dxmwx.org, ttkan.co, piaotia.com, ixdzs8.com),
then uploads (EPUB/MOBI/PDF ported from the PDF Reader) and AO3. A site without a TOC
declares `has_toc=False` and `list_sections` follows next links instead.

### 3.2 Translation engine

Replaces the generation half of `app/pipeline/translator.py` (`Translator._generate`,
`load_model`). The chunking, numbering and retry rules move to `core/stages/translate.py`
(section 9), so they work with any engine.

```python
class TranslationEngine(Protocol):
    capabilities: EngineCapabilities   # supports_batching, supports_token_block, max_context
    def generate(self, requests: list[GenerationRequest]) -> list[GenerationResult]
    # GenerationRequest: messages, sampling (from the model's config), seed, block_list_id
    # GenerationResult: text, finish_reason, output_tokens, seconds
```

Adapters: `vllm` (production, batched, token block), `hf` (reference; one request at a
time; no token block, so the core falls back to retry-on-leak, per the "degrade
gracefully" rule).

### 3.3 TTS engine

Replaces `app/pipeline/tts.py` (`KokoroTTS`, `generate_chapter_audio`) and
`app/api/settings.py`'s preview pipeline.

```python
class TTSEngine(Protocol):
    capabilities: TTSCapabilities      # languages, voices, supports_voice_mix
    def render(self, sentences: list[Sentence], preset: VoicePreset) -> RenderedAudio
    # RenderedAudio: samples (or encoded bytes), sample_rate, per-sentence (start_s, end_s)
```

The per-sentence timings are what make the alignment file possible: Kokoro already
renders utterance by utterance (`split_into_utterances`), so recording the offset of each
one costs nothing.

### 3.4 Repository (works, sections, library, notes, jobs)

Replaces every raw SQL statement in `app/api/*.py`, `app/scrape_worker.py`, `app/main.py`
(`_mark_stale_jobs_interrupted`) and `app/database.py`. Split by concern so no one
interface becomes a junk drawer:

```python
class WorkRepository(Protocol):
    def get_work(self, work_id) -> Work | None
    def find_by_source(self, identity: SourceIdentity) -> Work | None   # dedup
    def save_work(self, work: Work) -> None
    def sections(self, work_id) -> list[Section]
    def upsert_sections(self, work_id, sections: list[Section]) -> None
    def stage_state(self, section_id, stage) -> StageState | None
    def record_stage(self, section_id, stage, result: StageRecord) -> None

class LibraryRepository(Protocol):
    def entries(self, user_id) -> list[LibraryEntry]
    def entry(self, user_id, work_id) -> LibraryEntry | None
    def save_entry(self, entry: LibraryEntry) -> None
    def mark_listened(self, user_id, work_id, section_id, listened: bool) -> None
    def save_progress(self, user_id, work_id, progress: Progress) -> None
    def notes(self, work_id, viewer: str) -> list[Note]       # own + shared
    def save_note(self, note: Note) -> None
    def settings(self, user_id) -> dict[str, Any]

class JobRepository(Protocol):          # the queue's storage; rules live in core/queue
    def enqueue(self, jobs: list[JobSpec]) -> None
    def lease(self, pool: str, worker_id: str, limit: int, now: datetime) -> list[Lease]
    def heartbeat(self, lease_ids: list[str], now: datetime) -> None
    def complete(self, lease_id: str, outcome: JobOutcome) -> None
    def expire(self, now: datetime) -> int
```

Adapter: SQLite (`adapters/persistence/sqlite/`), the only code that writes SQL. Only the
server constructs it (invariant: only the server writes the database).

### 3.5 Text and audio storage

Replaces `app/pipeline/chapter_storage.py` (`zh_path`, `write_en`, ...) and the path
building in `tasks.py` and `tts.py`.

```python
class SectionStore(Protocol):
    def read(self, work_id, section_id) -> SectionDoc | None      # the per-section JSON
    def write(self, work_id, section_id, doc: SectionDoc) -> str  # returns content hash
    def audio_path(self, work_id, section_id, render_key) -> StorageKey
    def open_audio(self, key: StorageKey) -> BinaryIO
    def write_audio(self, key: StorageKey, data) -> AudioInfo     # duration, bytes
```

Adapter: `datadir` (today's shared drive). A `legacy` reader in the same adapter serves
`novels/<id>/chapter_NNNN.{zh,en}.txt` and existing MP3s in place, so migration copies
nothing (section 6.4).

### 3.6 Work queue

The server side is `JobRepository` + `core/queue`. The worker side is a port too, so the
worker can be tested without a server:

```python
class WorkSource(Protocol):            # worker's view of the queue
    def lease(self, pool: str, limit: int, wait_s: int) -> list[contracts.v1.Lease]
    def heartbeat(self, lease_ids: list[str]) -> None
    def submit(self, result: contracts.v1.StageResult) -> contracts.v1.Ack
```

Adapters: `http` (long-polls `/internal/v1`), `inprocess` (tests, and the server's own
acquire pool).

### 3.7 Identity

Replaces `app/identity.py` (`get_user_id`).

```python
class Identity(Protocol):
    def user_for(self, request_headers: Mapping[str, str]) -> UserId
```

Adapter: Tailscale (`Tailscale-User-Login`, lowercased, falling back to `local`, exactly
as today). Real accounts later are a second adapter; the core only ever sees `UserId`.

### 3.8 Notifier (optional, phase 1 end)

Today `/ws/notifications` accepts connections but nothing ever sends to it
(characterization bug 10). A `Notifier` port (`publish(event)`) with a websocket adapter
fixes that once the server owns stage completion events.

---

## 4. Contracts (`contracts/v1`)

One module both the server and the worker import. Pydantic models, so both sides validate.
Every message carries `contract: "v1"`; the server rejects a version it doesn't know with
HTTP 409 and a message saying which versions it accepts. Adding an optional field is
allowed within v1; renaming, removing or changing a meaning makes v2, which lives beside
v1 until no worker sends v1.

| Message | Direction | Fields |
|---|---|---|
| `LeaseRequest` | worker → server | `worker_id`, `pool` (`translate` / `render`), `limit`, `wait_s` (long-poll, ≤ 30), `capabilities` (engine id, supports_batching, voices) |
| `Lease` | server → worker | `lease_id`, `job_id`, `stage`, `work_id`, `section_id`, `expires_at`, `input` (one of the inputs below), `config` (the stage config snapshot) and `config_hash` |
| `TranslateInput` | in `Lease` | `source_lang`, `target_lang`, `blocks: [{id, text}]`, `pre_rules_applied: bool`, `glossary` (later) |
| `RenderInput` | in `Lease` | `sentences: [{block_id, index, text}]`, `preset: VoicePreset`, `render_key` |
| `Heartbeat` | worker → server | `worker_id`, `lease_ids`, optional `progress` per lease |
| `TranslateResult` | worker → server | `lease_id`, `blocks: [{id, text}]`, `calls` (count, retries, tokens, seconds), `engine` (id, version), `warnings` |
| `RenderResult` | worker → server | `lease_id`, `audio_key`, `duration_s`, `bytes`, `alignment: [{block_id, start_s, end_s}]` |
| `StageFailure` | worker → server | `lease_id`, `kind` (`retryable` / `permanent` / `oom`), `message`, `detail` |
| `Ack` | server → worker | `accepted: bool`, `reason` (e.g. lease expired, superseded), `next_poll_s` |

`VoicePreset` is its own versioned format (shared with CALVIN later): `preset_version`,
`engine`, `voices: [{id, weight}]`, `speed`, `post: [{op, params}]`. Its hash is the
render key, so a voice change makes new renders and leaves old ones playable.

Text travels in the lease (blocks are small: a 3,000-character chapter is ~3 KB of JSON),
so the worker no longer needs the shared drive for text. Audio is still written to the
shared data dir by the worker in phase 1 (it's 261 GB; moving that is not phase 1's job),
and `RenderResult` reports the key. Open question 6.

---

## 5. Schema (draft DDL)

```mermaid
erDiagram
    works ||--o{ work_sources : "found at"
    works ||--o{ sections : has
    sections ||--o{ stage_records : "per stage"
    sections ||--o{ renders : "per voice preset"
    voice_presets ||--o{ renders : keys
    works ||--o{ library_entries : "shelved as"
    users ||--o{ library_entries : owns
    library_entries ||--o{ entry_tags : tagged
    library_entries ||--o{ listened_sections : listened
    library_entries ||--o| progress : "resume point"
    users ||--o{ notes : writes
    works ||--o{ notes : about
    sections ||--o{ jobs : "work items"
    works ||--o{ replacement_rules : "scoped to (or global)"
    users ||--o{ user_settings : has
```

```sql
CREATE TABLE schema_version (version INTEGER NOT NULL, applied_at TEXT NOT NULL, name TEXT NOT NULL);

-- Content: stored once, shared by every user.
CREATE TABLE works (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,              -- display title (translated if the source is Chinese)
    original_title TEXT,
    author TEXT,
    source_lang TEXT NOT NULL,        -- 'zh', 'en', ...; translate stage runs only if != target
    target_lang TEXT NOT NULL DEFAULT 'en',
    kind TEXT NOT NULL,               -- 'web_serial', 'upload_epub', 'upload_pdf', 'ao3', ...
    cover_key TEXT,                   -- storage key, not a path
    acquire_state TEXT NOT NULL DEFAULT 'pending',   -- pending / active / done / failed (whole-work TOC/info)
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE work_sources (           -- dedup: one row per canonical identity
    work_id TEXT NOT NULL REFERENCES works(id),
    source TEXT NOT NULL,             -- adapter id: 'funs.me', 'upload'
    identity TEXT NOT NULL,           -- canonical URL, or 'sha256:<file hash>'
    added_url TEXT,                   -- what the user pasted
    PRIMARY KEY (source, identity)
);
CREATE TABLE sections (
    id TEXT PRIMARY KEY,              -- 's0012' style within a work is the display id; this is global
    work_id TEXT NOT NULL REFERENCES works(id),
    ordinal INTEGER NOT NULL,         -- reading order, 1..n, no gaps
    label TEXT,                       -- source's own number/name ('Chapter 1690'); gaps live here
    title TEXT, title_translated TEXT,
    source_ref TEXT,                  -- chapter URL, or file + page range
    created_at TEXT NOT NULL,
    UNIQUE (work_id, ordinal)
);
CREATE TABLE stage_records (          -- the current output of each stage for a section
    section_id TEXT NOT NULL REFERENCES sections(id),
    stage TEXT NOT NULL,              -- acquire / normalize / translate / speech_prep / validate
    state TEXT NOT NULL,              -- done / failed / skipped (e.g. translate when lang == target)
    input_hash TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    output_hash TEXT,                 -- hash of this stage's blocks in the section JSON
    detail TEXT,                      -- JSON: counts, warnings, validator findings, legacy markers
    updated_at TEXT NOT NULL,
    PRIMARY KEY (section_id, stage)
);
CREATE TABLE voice_presets (
    hash TEXT PRIMARY KEY,            -- render key
    name TEXT NOT NULL,
    body TEXT NOT NULL,               -- the VoicePreset JSON
    created_at TEXT NOT NULL
);
CREATE TABLE renders (
    section_id TEXT NOT NULL REFERENCES sections(id),
    preset_hash TEXT NOT NULL REFERENCES voice_presets(hash),
    input_hash TEXT NOT NULL,         -- speech_prep output hash it was rendered from
    audio_key TEXT NOT NULL,
    duration_s REAL, bytes INTEGER,
    alignment TEXT NOT NULL,          -- 'full' / 'none' (legacy MP3s)
    created_at TEXT NOT NULL,
    PRIMARY KEY (section_id, preset_hash)
);
CREATE TABLE replacement_rules (      -- today's two tables, merged
    id TEXT PRIMARY KEY,
    stage TEXT NOT NULL,              -- 'translate' (pre, on source) / 'speech_prep' (post, on English)
    work_id TEXT REFERENCES works(id),    -- NULL = global
    find_text TEXT NOT NULL, replace_text TEXT NOT NULL,
    created_by TEXT,                  -- user id, for the record (rules stay shared)
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);

-- People and their libraries.
CREATE TABLE users (id TEXT PRIMARY KEY, display_name TEXT, created_at TEXT NOT NULL);
CREATE TABLE library_entries (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id),
    work_id TEXT NOT NULL REFERENCES works(id),
    preset_hash TEXT REFERENCES voice_presets(hash),   -- NULL = user's default
    added_at TEXT NOT NULL,
    UNIQUE (user_id, work_id)
);
CREATE TABLE entry_tags (entry_id TEXT NOT NULL REFERENCES library_entries(id), tag TEXT NOT NULL,
                         PRIMARY KEY (entry_id, tag));
CREATE TABLE listened_sections (entry_id TEXT NOT NULL REFERENCES library_entries(id),
                                section_id TEXT NOT NULL REFERENCES sections(id),
                                listened_at TEXT NOT NULL, PRIMARY KEY (entry_id, section_id));
CREATE TABLE progress (               -- one resume point per entry
    entry_id TEXT PRIMARY KEY REFERENCES library_entries(id),
    section_id TEXT NOT NULL REFERENCES sections(id),
    position_s REAL NOT NULL DEFAULT 0,
    block_id TEXT,                    -- once renders have alignment
    speed REAL NOT NULL DEFAULT 2.0,
    updated_at TEXT NOT NULL
);
CREATE TABLE notes (
    id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL REFERENCES works(id),
    section_id TEXT REFERENCES sections(id),   -- NULL = book note
    block_id TEXT,                    -- optional anchor for read-along
    author_id TEXT NOT NULL REFERENCES users(id),
    title TEXT NOT NULL DEFAULT '', body TEXT NOT NULL DEFAULT '',
    shared INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE user_settings (user_id TEXT NOT NULL REFERENCES users(id), key TEXT NOT NULL,
                            value TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (user_id, key));

-- Work queue.
CREATE TABLE queue_order (            -- user-visible order of works being processed
    work_id TEXT PRIMARY KEY REFERENCES works(id),
    position INTEGER NOT NULL UNIQUE, -- UNIQUE fixes today's duplicate-position bug
    paused INTEGER NOT NULL DEFAULT 0,
    requested_by TEXT REFERENCES users(id),
    updated_at TEXT NOT NULL
);
CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    section_id TEXT NOT NULL REFERENCES sections(id),
    stage TEXT NOT NULL,
    render_key TEXT,                  -- render jobs only
    pool TEXT NOT NULL,               -- acquire (server) / translate / render
    state TEXT NOT NULL,              -- pending / leased / done / failed / cancelled
    priority_hint INTEGER NOT NULL DEFAULT 0,  -- e.g. upload first-section boost
    attempts INTEGER NOT NULL DEFAULT 0,
    lease_id TEXT, leased_by TEXT, lease_expires_at TEXT,
    input_hash TEXT NOT NULL, config_hash TEXT NOT NULL,
    last_error TEXT,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    UNIQUE (section_id, stage, render_key)
);
CREATE INDEX idx_jobs_lease ON jobs(pool, state, lease_expires_at);
```

*Changed in phase 1 (built as `0001_initial.sql`; DESIGN_LOG D2):* `works.removed_at` and
`sections.removed_at` (soft delete, so the old API's delete routes keep listened marks,
notes and rules anchored, as they did before); `sections.number` (the source's chapter
number, which the old routes address chapters by; unique among live sections); 
`stage_records.output_key` (where the output lives, e.g. a legacy text file); nullable
`renders.audio_key` (legacy rows marked audio_ready without a file); `jobs.render_key`
defaults to `''` (SQLite treats NULLs as distinct, so the UNIQUE would not hold); and three
transitional tables only the compatibility layer uses, dropped at cutover:
`compat_work_state` (stored chapter counters and `queue_status` active/scraping),
`compat_jobs` (the whole-novel jobs `/api/jobs` lists) and `compat_settings`.

Notes per table:

- **works / work_sources:** a work is the content; `work_sources` is how we recognize it
  again, so two users adding the same URL get one work and pay for the GPU once.
- **sections:** `ordinal` is the order, `label` is what the source calls it. Today
  `chapter_number` does both, which is why 15 novels have gaps (206 missing numbers) and 9
  don't start at 1.
- **stage_records:** the "what's done" table. One row per section per stage, holding the
  hashes the staleness check needs. The text itself is in the section JSON.
- **renders:** one per section per voice preset; `alignment = 'none'` for migrated MP3s.
- **replacement_rules:** one table with a `stage` column instead of two copies. Rules stay
  shared across users (they change shared content). Open question 4.
- **library_entries and friends:** everything per user. Tags move here (today they're per
  novel and shared, characterization bug 13).
- **queue_order:** replaces `novels.queue_position/queue_status`. `UNIQUE(position)` makes
  the partial-reorder bug (two novels at position 1) impossible.
- **jobs:** one row per section per stage (per render key). Replaces both today's `jobs`
  table (which tracked whole-novel runs) and the chapter `status` column.
- **term_dictionaries / novels.dictionary_id:** exist in the production DB but not in
  `app/database.py`'s schema; 0 rows and 0 non-null values. Dropped.

---

## 6. Migration

### 6.1 How it runs

Numbered migrations in `adapters/persistence/sqlite/migrations/` (`0001_initial.sql`,
`0002_import_legacy.py`, ...), applied by `apps/cli/migrate.py`, recorded in
`schema_version`. The import migration:

1. runs inside one transaction against a **copy** first (`--dry-run` prints counts and
   every edge case below, then rolls back);
2. creates the new tables, copies data, and renames old tables to `legacy_*` (kept for
   rollback and for the compatibility layer's tests until cutover is signed off);
3. checks invariants after copying (every listened mark points at a section, every
   audio_ready chapter has a render, counts per work match) and aborts on any mismatch.

*Changed in phase 1:* a migration `0000_legacy_rename` runs first and renames the old tables
to `legacy_*`, because the new schema reuses three old names (`notes`, `user_settings`,
`jobs`). The import (`0002_import_legacy`) then reads from `legacy_*`. The old app must
never start on a migrated database. Results on the real data:
[migration_dry_run.md](migration_dry_run.md).

Today's `init_db()` (ALTER TABLE if a column is missing, path rewrites) becomes
migrations 0000-era history: the import migration requires a DB that already has every
column `init_db` adds.

### 6.2 Table and column mapping

| Old | New | Notes |
|---|---|---|
| `novels.id` | `works.id` | ids kept, so URLs and the PWA's cached ids keep working |
| `novels.title` | `works.title` (+ `original_title` if Chinese) | 7 novels still have Chinese titles |
| `novels.source_url` | `work_sources (source, identity, added_url)` | canonicalized by the source adapter; dedup below |
| `novels.cover_image_path` | `works.cover_key` | 118 have covers, 7 don't |
| `novels.total_chapters`, `processed_chapters` | dropped (computed) | out of sync today: 3 and 6 novels |
| `novels.status` | `works.acquire_state` + derived | `completed`/`pending`/`failed` → derived from stage records |
| `novels.queue_position`, `queue_status` | `queue_order (position, paused)` | `paused` → `paused=1`; `queued` → `paused=0`; NULL → no row |
| `chapters.id` | `sections.id` | kept |
| `chapters.chapter_number` | `sections.label` + `sections.ordinal` | ordinal = rank by chapter_number within the work |
| `chapters.title`, `title_english` | `sections.title`, `title_translated` | 80,032 chapters have no English title yet |
| `chapters.source_url` | `sections.source_ref` | |
| `chapters.status` | `stage_records` + `jobs` | table 6.3 |
| `chapters.pre_replacements_hash` | `stage_records(translate).input_hash = 'legacy:'+hash` | |
| `chapters.post_replacements_hash` | `stage_records(speech_prep).input_hash = 'legacy:'+hash` | |
| `chapters.audio_path`, duration, size | `renders` (preset = migrated voice, `alignment='none'`) | |
| `.zh.txt` / `.en.txt` files | read in place by the storage adapter's legacy reader | section JSON written when a stage next touches the section |
| `playback_state` | `progress` (per library entry) | |
| `listened_chapters` | `listened_sections` | chapter number → section id |
| `user_settings` | `user_settings` | keys unchanged |
| `novel_tags` | `entry_tags` on Alan's entries | decision 7 |
| `notes` | `notes` (author kept, chapter → section) | |
| `pre/post_translation_replacements` | `replacement_rules` (`stage` = translate / speech_prep) | |
| `jobs` | not migrated (history only) | 945 rows: 876 completed, 31 interrupted, 29 cancelled, 9 failed; kept in `legacy_jobs` |
| `term_dictionaries`, `novels.dictionary_id` | dropped | empty |

### 6.3 Status mapping

| Old chapter status | Count | New stage records | Jobs created |
|---|---:|---|---|
| `scraped` | 79,749 | acquire done, normalize done (from `.zh.txt`) | translate `pending` only if the work is in `queue_order`, else none |
| `translated` | 1 | + translate done (`legacy`) | render `pending` (*changed in phase 1:* the old worker does speech prep and TTS in one go, so phase 1 has one render job; split at step 13 if needed) |
| `audio_ready` | 55,667 | + translate done, speech_prep done, validate `skipped (legacy)`; render with `alignment='none'` | none |
| `error` | 284 (30 novels) | acquire + normalize done; translate `failed`, `detail.legacy_error` | translate `failed` (attempts 1), retryable from the UI |

`validate` is recorded as `skipped (legacy)` rather than passed: those chapters never went
through the new checks, and the UI can offer "re-check" without claiming they're clean.

### 6.4 Users and libraries

| User id in old data | Rows | Goes to |
|---|---:|---|
| Alan's Tailscale login | 118 playback rows, 14,708 listened marks over 118 novels, 6 settings, 2 notes (1 shared chapter note, 1 private book note) | Alan's library: an entry for **every** work (125), with his progress, listened marks and settings; the 129 tag rows (`chinese` ×125, `cultivation` ×4) become tags on his entries |
| `''` (pre-per-user rows) | 0 in this backup | Alan, per decision 7 (none to move today) |
| `local` (no header) | 0 in this backup | Alan, per decision 7 (none to move today) |
| Port | none | empty library |

Notes keep their author (Alan's login).

### 6.5 Edge cases found in the real data

| Case | Count | Proposed handling |
|---|---:|---|
| Same source URL added twice | 3 URLs → 6 novels (all funs.me) | Merge into one work each (section 6.6) |
| …same title, same chapters (1978.html, 2462.html) | 2 pairs | Keep the copy with more audio_ready as the work; the other's listened marks are unioned in; latest progress wins; the other's audio stays as a second render source for sections the winner lacks |
| …different titles and chapter counts (1333.html: 299 vs 100 chapters) | 1 pair | **Merged too** (resolved, question 3: same novel, re-added after the first copy broke). Chapters map by number (the copies share no chapter URLs) |
| Chapter URLs shared between novels | 4,726 | All belong to the duplicate pairs above |
| Novel with 0 chapters | 1 (69shuba.tw, a site that can't be scraped) | work with `acquire_state = failed`, no sections |
| Gaps in chapter numbers | 206 missing numbers in 15 novels | ordinal renumbers 1..n; label keeps the original |
| First chapter number isn't 1 | 9 novels | same |
| `total_chapters` ≠ chapter rows | 3 novels | dropped column; counts computed |
| `processed_chapters` ≠ audio_ready rows | 6 novels | same |
| Listened marks pointing at a missing chapter | 2 | dropped, listed in the migration report |
| Chapter rows whose novel row no longer exists (*found in phase 1*) | 3,203 in 3 deleted novels | dropped, counted in the migration report |
| audio_ready chapters with no stored rule hash | 2,601 (post) / 2,602 (pre) | `input_hash = 'legacy:none'`; shown as "rendered before rules were tracked", not stale |
| Paused novels with unprocessed chapters | 41 of 41 paused | `queue_order.paused = 1`; their pending translate jobs exist but aren't leased |
| `completed` novels still queued | 2 (+ 41 paused) | status is derived now, so this can't recur (characterization bug 5) |
| Audio on the shared drive | 55,667 MP3s, 8,328 hours, 261 GB | **not copied or moved**: renders point at existing paths (`legacy/novels/<id>/chapter_NNNN.mp3` keys) |

### 6.6 Dedup by source identity

The source adapter canonicalizes the URL (`funs.me/book/1978.html` and
`www.funs.me/book/1978.html?from=x` are the same identity). On import, novels with the same
identity merge as in 6.5. When a user adds a URL whose identity already exists, they get a
library entry for the existing work and no new scraping or GPU work.

---

## 7. Stages, hashes and staleness

Each stage is a pure function in `core/stages/`: inputs + config → outputs. Every stage
record stores an **input hash** (what it was given) and a **config hash** (how it was
told to work). A stage is stale when either differs from what it would be given now.

| Stage | Runs on | Input hash covers | Config hash covers | Output |
|---|---|---|---|---|
| acquire | server pool | source identity + section ref | source adapter id + version | raw text (+ title) |
| normalize | server pool | raw text hash | normalizer version + its params | source blocks `s0012.b0001…` |
| translate | worker (translate pool) | source blocks hash + applicable `translate` rules (sorted, hashed like `hash_rules` today) | model id, quantization, prompt template, sampling, chunk size, token-block list hash, engine adapter version | translation blocks (same ids) |
| speech_prep | server or worker (cheap) | translation (or source, if no translation) hash + applicable `speech_prep` rules | speech-prep version (annotation stripping, number reading, sentence splitter) | speech blocks + sentences |
| validate | server | speech blocks hash + source block id list | validator version + thresholds | pass, or findings → back to translate |
| render | worker (render pool) | speech_prep output hash | voice preset hash + TTS engine/model version | audio + alignment |

Staleness, as a picture: a change flows down until it reaches a stage whose input didn't
actually change.

```mermaid
flowchart LR
    rule["edit a translate rule"] --> t["translate: input hash changed → stale"]
    t -->|re-run| sp["speech_prep: input changes only if translation text changed"]
    sp --> r["render: re-run only if speech text changed"]
    voice["change voice preset"] --> r2["render with new key; translate untouched"]
```

- **Input stale** (upstream output or rules changed): re-run is needed for correctness; the
  queue can do it automatically for works in the queue.
- **Config stale** (new prompt, new model, new voice version): shown, not automatic.
  Re-translating 55,000 chapters because the prompt changed is a decision, not a side
  effect. The UI offers "re-run with current settings" per work.
- Legacy records carry `legacy:` hashes, compared the way today's
  `_annotate_staleness` (in `app/api/chapters.py`) compares rule hashes, so today's stale
  icons keep working through the compatibility layer.

---

## 8. Queue and leases

**Job states:** `pending → leased → done`, with `leased → pending` on lease expiry
(attempts + 1), `leased → failed` after 3 attempts or a `permanent` failure, `failed →
pending` on user retry, and `cancelled` when a work leaves the queue. Jobs are only created
when their upstream stage is done, so there's no "blocked" state to keep in sync.

**Priority** (computed at lease time, so a reorder applies to the very next lease):

1. works in `queue_order`, not paused, by `position`;
2. within a work, by section `ordinal`;
3. **upload boost:** for an uploaded work, section 1 goes through every stage before
   section 2 starts translating (first-section-first), so listening can start in a minute;
4. render jobs before translate jobs of later sections of the same work (a finished
   translation becomes audio before the worker races ahead), within the same position.

**Leases:** the worker long-polls `POST /internal/v1/leases` (holds up to 30 s when idle,
replacing Redis pub/sub and `notify_queue_changed`). Lease timeouts: translate 10 min, render
10 min, acquire 5 min, each extended by heartbeats every 30 s. The server expires stale
leases on every lease call, so a crashed worker's jobs come back without a sweeper.

**Pause:** a paused work gets no new leases; leased jobs finish and their results are kept.
**Cancel / remove from queue:** pending jobs → cancelled; **chapter rows are never deleted**
(characterization bug 1: today removing from the queue deletes scraped and error chapters).

**Pools in one worker process:** a translate pool (leases up to N sections, sends their
chunks to vLLM as one concurrent batch) and a render pool (Kokoro, one section at a time),
each its own loop against the same `WorkSource`. They share the GPU: vLLM at
`--gpu-memory-utilization` 0.6 leaves room for Kokoro.

**Celery and Redis are removed:** `app/pipeline/tasks.py`'s `celery_app` and
`dispatcher_loop`, `app/queue_signal.py`, `start.py`'s Redis launch, and the `celery`
config section. The server-side scrape (`app/scrape_worker.py`, run today with
`asyncio.create_task`) becomes the acquire pool, running in the server process against the
same jobs table, so scrapes survive a restart instead of being marked interrupted.

---

## 9. Translate and validate: starting from Alan's numbered chunks

Alan's fix (`origin/waterlock`, commit `97769de`) is the starting point for both stages:

- **Chunking:** paragraphs → pieces of ≤ 800 characters on sentence boundaries
  (`_split_long_paragraph`) → batches of ≤ 800 characters, each paragraph prefixed `[n]`.
  In the new model the `[n]` numbers are the block ids, so the alignment from source block
  to translated block is exact by construction.
- **Coverage check:** parse `[n]` markers; a block that's missing, or has under 0.3 words
  per Chinese character (≥ 40 characters), is re-translated alone at the normal
  temperature, then at 0.9. This *is* the validate stage's "every source block covered"
  rule; validate re-checks it on the final text, plus no CJK and no tone-marked pinyin.
- **What changes for the new engine:** batches go to vLLM concurrently, with the CJK token
  block on (so leaked Chinese is prevented at sampling time rather than patched by
  Opus-MT afterwards). Single-block retries are just more requests in the next batch.

### 9.1 What tonight's regression run says

Three configs, 10 chapters × 3 seeds each (`perf_regress_baseline.md`; summary in
`PERF_LOG.md`, 2026-12-10):

| | Production translator | Alan's translator | vLLM AWQ + token block |
|---|---:|---:|---:|
| Chapters failed | 3 | 1 | 0 |
| Paragraphs dropped outright (est.) | ~8 | 0 | ~3 |
| Misnumbered paragraph pairs | n/a | 66 | 10 |
| Samples with leftover Chinese | 7 of 30 | 20 of 30 | 0 of 30 |
| Looping paragraph reaching the output | 0 | 1 | 0 |

So Alan's numbered chunks fix the drops, and the token block fixes the leakage; neither
alone is enough. Three adjustments follow from what got through:

1. **Penalty 1.15, not 1.05**, until a run separates chunking from penalty (Alan's
   translator leaked in 20 of 30 samples vs 7; the two changes are confounded, so this is
   the cautious choice, and with the token block on, leaked characters can't be emitted
   either way).
2. **Validate checks per block, not only "too short":** a length band per block (English
   1.2–8× the Chinese, for source blocks of 10+ characters) catches content filed under the
   wrong number, which today's 40-character minimum lets through; a character-loop check
   catches `"Liiii…"`; a near-duplicate check across neighbouring blocks catches text
   that a retry added twice. A failed block is re-sent **with its neighbours** (re-sending
   it alone is what duplicates text).
3. **A misnumbered batch is re-sent whole**, smaller, rather than patched block by block.

The new runner (`bench.regress`) measures all of these, so step 11 of the implementation
order is checked against tonight's numbers.

---

## 10. Order of implementation

Small steps, each verifiable on its own. Characterization tests (phase 0a) stay green
throughout except where a step deliberately fixes a listed bug, in which case that step
regenerates the snapshot and says so.

| # | Step | Verified by |
|---|---|---|
| 1 | `readaloud/base`: domain models, ids, config split (no behavior change) | unit tests |
| 2 | `contracts/v1` message types | round-trip tests (serialize → parse → equal) |
| 3 | Migration framework + `0001_initial.sql` (new tables, empty) | migrate a copy of `dev-data`; schema_version row |
| 4 | Import migration + dry-run report | run on a dev-data copy: counts in 6.3–6.5 match; invariant checks pass; run twice → identical |
| 5 | SQLite repository adapter (works, sections, library, notes) | unit tests against the migrated copy |
| 6 | Compatibility layer: today's `/api` routes on the repository, one router at a time (read routes first) | characterization snapshots, route by route |
| 7 | Storage adapter (section JSON + legacy reader) | read every local dev novel's sections through it; byte-equal text |
| 8 | Queue: jobs, leases, priority in `core/queue` + `/internal/v1` | unit tests with a fake clock (expiry, reorder, pause, upload boost) |
| 9 | Acquire pool on the server, wrapping today's scraper as one adapter | scrape a small novel into a dev DB; compare with old path |
| 10 | Split the scraper into one adapter per site | recorded-HTML fixture tests per site |
| 11 | Worker: long-poll client + translate pool (vLLM adapter, numbered chunks) | regression runner (`bench.regress`) against the new path: coverage and leakage at least as good as tonight's best config |
| 12 | Validate stage | unit tests with known-bad outputs (CJK, pinyin, missing block) |
| 13 | Render pool + alignment files | render a dev section; alignment times are monotone and cover the audio |
| 14 | Cut over the worker; remove Celery, Redis, `dispatcher_loop`, `queue_signal` | end-to-end on dev data; old worker can't start |
| 15 | `/api/v2` skeleton (works, library, sections, renders), documented | contract tests; PWA still on compat |

Steps 1–8 touch no production behavior and can land in any order after their
dependencies; step 14 is the only cutover.

---

## 11. Open questions (all resolved)

1. **Package name and location.** New code in a fresh `readaloud/` package beside `app/`,
   or grow `app/` in place? *Recommended: `readaloud/`*, so moved and unmoved code are easy
   to tell apart and the old tree can be deleted in one go at the end.
   **Resolved:** a fresh `readaloud/` package beside `app/`.
2. **One database file or two?** Import into new tables in the same SQLite file (old ones
   renamed `legacy_*`), or a fresh file? *Recommended: same file*, one writer, one backup,
   and the compatibility layer can be tested against both shapes during the move.
   **Resolved:** same file; old tables renamed `legacy_*`, not deleted.
3. **The 1333.html pair** ("Strongest Cultivation Student in the Metropolis", 299 chapters,
   and "Record of Cultivation Professor's Life", 100 chapters, same URL). Merge, or keep as
   two works? *Recommended: keep as two works* and flag for Alan to check; merge the other
   two pairs automatically.
   **Resolved:** the same novel (Alan re-added it after the first copy broke; the title was translated differently). All three pairs merge by one rule: the copy with more audio_ready chapters becomes the work, listened marks are combined, the latest progress wins, and the other copy's audio fills chapters the winner lacks. Every merge is listed in the migration report.
4. **Replacement rules: shared or per user?** They change shared content (a translate rule
   changes the translation everyone hears), so per-user rules would mean per-user
   translations. *Recommended: shared, with `created_by` recorded*; revisit if real
   accounts arrive.
   **Resolved:** shared, recording `created_by`. Keep the design open to per-user rules later (not built).
5. **When to write section JSON for the ~135,000 migrated chapters.** All at migration (a
   big write to the shared drive), or lazily when a stage next touches a section?
   *Recommended: lazily*, with the legacy reader serving `.zh.txt`/`.en.txt` until then.
   **Resolved:** lazily; the legacy reader serves `.zh.txt`/`.en.txt` until then.
6. **Who writes audio files in phase 1?** The worker writes MP3s straight to the shared
   drive (as today), or uploads them to the server, which writes them? *Recommended: worker
   writes to the shared drive for phase 1* (it's the same machine as the GPU and the files
   are big); the `RenderResult` carries the key, and the server only records it. An upload
   adapter can replace this later without touching the core.
   **Resolved:** in phase 1 the worker writes audio straight to the shared drive; the server records the key.
7. **Migrated translations without block alignment.** Today's `.en.txt` files don't map
   paragraph-for-paragraph to the source (merges and splits). Store them as one unaligned
   translation per section (read-along shows the section, not the block), or re-translate
   to get block ids? *Recommended: store unaligned*, mark `alignment: none`, and re-translate
   only when a work is re-queued or a user asks.
   **Resolved:** stored unaligned (`alignment: none`).
8. **Which voice preset do migrated renders get?** One preset built from the current
   `tts.voice` in config (`af_bella`, speed 1.0), or "unknown legacy voice"? *Recommended:
   a `legacy-af_bella` preset*, since every existing MP3 was rendered with whatever voice was
   configured at the time and the config history isn't recorded.
   **Resolved:** a `legacy-af_bella` preset (built from `tts.voice` at migration time).
9. **Playback speed: per user setting or per library entry?** Today it's both
   (`user_settings.playback_speed` and `playback_state.playback_speed`). *Recommended: keep
   both*, entry overrides user default, as today.
   **Resolved:** keep both; the entry's speed overrides the user's default.
10. **Sampling for the translate stage.** Production's 1.15 repetition penalty, or Alan's
    1.05? *Recommended: 1.15 with the token block* (section 9.1). Alan's translator leaked
    in 20 of 30 samples vs 7 for production, though chunking and penalty were changed
    together; a run of Alan's chunking at 1.15 would settle which one did it. Worth asking
    Alan why he lowered it: if 1.15 was hurting text that legitimately repeats, the blind
    review should show it.
    **Resolved:** repetition penalty 1.15 plus the CJK token block, keeping Alan's numbered chunks and retries (config only in phase 1; the translate stage itself is step 11).
11. *(Added in phase 1.)* **Phase 0 bug 12** (user data stored for chapters and novels that
    don't exist): the new schema's foreign keys can't hold it.
    **Resolved (Port):** fixed, not reproduced. Listened marks, playback and the
    localStorage migration ignore a missing chapter or novel (same 200 response); a note
    on a missing chapter and a rule for a missing novel return 404.
