# Read Aloud

Chinese light novel to English audiobook pipeline. Scrapes novels from supported sites, translates Chinese to English using Qwen 2.5 7B Instruct (with an Opus-MT safety net), generates speech with Kokoro TTS, and serves everything via a FastAPI + PWA interface.

## Project Board

Track progress and planned features on the [Trello board](https://trello.com/b/T7eSVh01/read-aloud-tts).

## Current Status

The full end-to-end pipeline is working: scrape → translate → TTS → audio.

**Working:**
- **Web scraper** — multi-site support with per-domain CSS selector profiles (funs.me, dxmwx.org, ttkan.co, piaotia.com, ixdzs8.com, and archiveofourown.org for stories in English or Chinese), with site aliases and an optional headless-browser fetcher for sites with bot protection
- **Translation** — Qwen 2.5 7B Instruct via HuggingFace Transformers, with Traditional→Simplified Chinese conversion (OpenCC) and an Opus-MT safety net for any Chinese the model leaves untranslated
- **TTS** — Kokoro (`kokoro` package) with all its 54 voices, grouped by language (28 English; the 26 of other languages read English with their accent, in an English voice's rhythm, DESIGN_LOG D58), voices of your own made in CALVIN's voice workbench (DESIGN_LOG D57), voice preview, and voice selection via API
- **User-managed find/replace** — two scopes: pre-translation rules rewrite the Chinese source before Qwen sees it (handy for pinning English placeholders so Qwen passes them through verbatim); post-translation rules rewrite the English output before Kokoro reads it (handy for fixing TTS mispronunciations like `feng shui → fĕng shwā'`). Each rule can be scoped to one novel or set as global. Whole-word case-insensitive matching for the post rules; plain longest-first substring for the pre rules. In the new pipeline (`readaloud/`) a pre rule from Chinese to English is a glossary entry: the model is told the translation instead of finding English in the text, and each book's Word fixes list the words it had to guess.
- **Re-process TTS** — per-chapter "regenerate audio only" path that skips Qwen and reuses the existing English text with the latest TTS rules. Chapters whose stored rule-set hash diverges from the current one are flagged with a stale icon in the chapter list.
- **Audio processing** — WAV→MP3 conversion via FFmpeg, playback speed adjustment, duration detection
- **Celery pipeline** — full orchestration (scrape → translate → TTS) with progress tracking, plus individual tasks for scraping, translation, and audio generation
- **API** — REST endpoints for novels (CRUD, update/add chapters), chapters (list, audio streaming, re-process TTS), jobs (status/progress), find/replace rules (pre + post, per-novel + global), settings (voice list/select/preview), and WebSocket for real-time updates
- **PWA frontend** — vanilla HTML/CSS/JS with Service Worker for offline support
- **One-command launcher** — `python start.py` starts Redis, Celery, and FastAPI together

## Requirements

- Python 3.11+
- NVIDIA GPU with CUDA (tested on RTX 5090)
- Redis
- FFmpeg

## Setup

```bash
# Create and activate virtual environment
py -3.11 -m venv venv
.\venv\Scripts\activate        # Windows
# source venv/bin/activate     # Linux/macOS

# Install dependencies
pip install -r requirements.txt

# Additional dependencies not in requirements.txt:
pip install opencc-python-reimplemented torch
```

## Running

### Quick start

```bash
python start.py
```

This starts Redis, a Celery worker, and the FastAPI server in one command. Press Ctrl+C to stop everything.

### Manual start

```bash
# 1. Start Redis
docker compose up -d

# 2. Start a Celery worker
celery -A app.pipeline.tasks worker --loglevel=info --pool=solo

# 3. Start the FastAPI server
uvicorn app.main:app --host 0.0.0.0 --port 8800 --reload
```

The PWA frontend is served at `http://localhost:8800/` and the API docs at `http://localhost:8800/docs`.

## Configuration

Settings are read from `config.yaml` by default. Set the `READ_ALOUD_CONFIG` environment variable to load a different file (relative paths resolve from the repository root). `config.yaml.example` is a template for a single machine running everything. The real config files are gitignored because they hold IPs and paths.

- **scraper** — per-site profiles, request delay, retry count, user agent
- **translation** — model path, max decoding length, temperature, device
- **tts** — engine (Kokoro), voice (for the books of people who haven't chosen their own in Settings), speed, language code, device, sample rate, output format, paragraph pause duration
- **server** — host, port, data directory, database path
- **celery** — Redis broker and result backend URLs
- **internal_api** — the server URL the worker uses for `/internal/*` calls

### Scraper site profiles

Each entry under `scraper.sites` is keyed by the site's canonical domain (without `www.`). Profiles can set `content_selector`, `title_selector`, `next_page_selector`, `encoding`, and `notes`. The scraper also has site-specific code keyed on the canonical domain, so a new site may need changes in `app/pipeline/scraper.py` as well as a profile.

- `aliases` — other domains that are the same site (mirrors, regional domains). They resolve to the canonical profile, including its site-specific code.
- `request_delay_seconds` — the least time between two requests to this site, if it wants more than the general delay (new server only).
- `use_browser` — fetch pages with headless Chromium through Playwright instead of httpx. Needed for sites with Cloudflare or bot challenges. `browser_wait_time` sets the milliseconds to wait for JavaScript after the page loads.

Playwright needs its browser installed on the machine that scrapes (the server, see below): `python -m playwright install --with-deps chromium`.

## Users

Listening state is stored per user on the server: playback position, which chapters are marked as listened, and the sort, hide-read and playback speed settings. The user is taken from the `Tailscale-User-Login` header that `tailscale serve` adds to requests it proxies. Requests without the header (direct access to port 8800, local development) share a single `local` user.

The header is trusted as-is, so the server should only be reachable through Tailscale or another trusted network. Anyone who can reach port 8800 directly can send any login.

The first time a browser loads the app after this was added, it uploads what it had in localStorage to the current user and deletes it. Values the user already has on the server are not overwritten.

## Notes

A novel can have any number of notes, each with a title and some text, attached either to the whole novel or to one chapter. The novel page's notes button lists the novel's notes first and then the chapter notes, and a chapter's menu has an Add note entry. Notes are private to their author unless marked shared, in which case everyone who uses the site can read them but only the author can change or delete them. The sort and filter window can narrow the library to novels whose visible notes contain some text. That search is not saved.
## Server and worker split

The app can run on one machine, but it is built to run as two:

- **Server** — runs FastAPI and the PWA, Redis, and the scraper. It is the only process that writes the SQLite database. It serves audio and text from `server.data_dir`. It needs no GPU.
- **Worker** — runs on the GPU machine (translation with vLLM in WSL, narration with Kokoro). It asks the server for work and reports results through the server's `/internal/v1` endpoints. It writes audio files into `server.data_dir`. Start it with `python start_worker.py`. Ctrl+C finishes the chapters in progress (up to a minute) and shuts vLLM down; a second Ctrl+C stops at once, and closing the window also shuts vLLM down. Unfinished chapters go back to the queue.

Each machine uses its own config file, selected with `READ_ALOUD_CONFIG`. By convention these are `config.server.yaml` and `config.worker.yaml`. `start_worker.py` sets the worker's file for you.

What has to line up between the two:

- `server.data_dir` must point at the same storage on both machines (for example an NFS or SMB share). The worker writes files there and the server serves them. The database path should stay on the server only.
- `internal_api.base_url` on the worker must be the server's address as the worker reaches it, for example its `tailscale serve` URL. `internal_api.token` must be the same on both.
- `scraper` settings only matter on the server. `translation` and `tts` settings only matter on the worker.

On the server, the service can be run with `uvicorn app.main:app --host 0.0.0.0 --port 8800` and `READ_ALOUD_CONFIG=config.server.yaml`. Running `python start.py` instead starts Redis, a local Celery worker, and FastAPI together on one machine.

If `data_dir` is a network mount and audio requests fail with permission errors, remount the share. A mount that went stale after the file server rebooted can look like this.

### Voice previews

The play buttons in Settings play clips made ahead of time, because the server has no TTS engine. Make them once on the worker's machine:

```bash
python -m readaloud.apps.cli.voice_previews --config config.worker.yaml
```

It writes one MP3 per voice to `previews/` in `server.data_dir`. It runs on the CPU, so the worker can keep running. Run it again after adding a voice; add `--force` after changing `tts.speed` or the preview text.

### Your own voices

A voice saved in CALVIN's voice workbench can narrate books (DESIGN_LOG D57). In the app, press **Import voice** under You, choose the file that the workbench's "Save as..." wrote to `config/voice/presets`, and name it. The worker records its sample, and then it can be chosen (D59).

The same from the command line, which can also try a voice without adding it. On the worker's machine, set `tts.workbench_voices` in the config to the folder the workbench saves voices in, and then:

```bash
scripts\voices.bat add my_voice --name "My voice"    # offer it in the app; again after changing it, for a new version
scripts\voices.bat add my_voice --try sample.mp3     # only record a sample, and listen first
scripts\voices.bat list
scripts\voices.bat remove my_voice                   # books narrated in it keep it
```

It says which settings aren't taken over. The effects need `pyworld`, `pedalboard` and `scipy` on the worker's machine; the server needs none of them. `python -m bench.voice_match --workbench <CALVIN folder>` checks that a voice sounds the same in both programs.

## Previewing frontend changes

`dev_proxy.py` serves the `pwa/` folder from your checkout and forwards `/api` and `/ws` to a deployed server, so frontend changes show up in the browser on a refresh without deploying. It only needs a few packages, not the full `requirements.txt`:

```bash
pip install fastapi "uvicorn[standard]" httpx
python dev_proxy.py --upstream https://your-server.example.ts.net
```

Then open `http://localhost:8801` (change the port with `--port`). The upstream can also be set with the `READ_ALOUD_UPSTREAM` environment variable.

- Your machine has to be able to reach the server, so for a Tailscale-only server Tailscale must be running. The server sees the request as coming from your machine, so the user shown on the settings screen is your own Tailscale login.
- The proxy changes real data. Playing audio saves positions, and toggling tags or filters saves settings, all on the deployed server.
- Only `/api` and `/ws` are forwarded. The `/internal` endpoints used by the worker are not exposed.
- The proxy listens on `127.0.0.1` only. Backend (Python) changes still need a deploy.
- `localhost` registers its own service worker and cache, separate from the deployed site's.

The redesigned frontend is being built in `web/` (DESIGN_LOG D21). Preview it the same way, on another port, because the current app's service worker keeps answering on 8801:

```bash
python dev_proxy.py --upstream https://your-server.example.ts.net --dir web --port 8802
```

The server gives browsers `pwa/` until `server.frontend: web` is set in its config (DESIGN_LOG D25); until then the new one is at `/new/`.

`http://localhost:8802/parts.html` shows every shared part on one page. Its browser tests are `python -m pytest tests/web` (skipped when Playwright or its Chromium is missing).

## Project Structure

The code is being restructured into ports and adapters
([docs/restructure/PHASE1_PROPOSAL.md](docs/restructure/PHASE1_PROPOSAL.md)). The new code
lives in `readaloud/` beside the old `app/`, which is still what runs in production until
cutover. Imports in `readaloud/` only point down the layers (enforced by
`tests/unit/test_layers.py`).

```
readaloud/                 # new core (phases 1-2b), not deployed yet
  base/                    # layer 1: models, ids, clock, vocab, config/ (one file per area)
  contracts/v1/            # layer 1: versioned worker <-> server messages (leases, results, control)
  core/                    # layer 2: rules written against ports
    ports/                 # interfaces: works, library, rules, queue, storage, identity,
                           #   source, document (uploaded files), translation, tts
    stages/                # normalize, rejoin + source_text + stop_points (cut paragraphs, site ads, authors' notes), translate/ (numbered chunks + retries), speech_prep, heading (the title said first), as_written (uploads),
                           #   validate (the gate before TTS), render (layout + alignment file)
    validation/            # the checks: missing, CJK, pinyin, length band, loops, duplicates
    worker/                # engine lifecycle (decision E), gaming-mode trigger (decision F)
    queue/                 # lease rules, chapters ahead of each listener, queue service, lease inputs, result recording
    legacy/                # old-API status strings and the chapter-list row
    uploads.py             # rules for uploaded files: language, chapter length, identity
    part.py                # only some pages or chapters of an uploaded file
    book_matter.py         # which pages are the publisher's (contents, copyright, praise) and not narrated
    read_along.py          # a section's text matched to the times of its narration
    edits.py               # corrections people make to a chapter's text
    rules/replacements.py  # find/replace rules and their staleness hash
    voices.py              # the voices people can choose: the engine's and added ones
    glossary.py            # which of those rules are fixed translations, shown to the model as a list
    sources/               # identity.py (canonical source URLs, dedup), url_backfill.py (missing
                           #   chapter URLs from a site's chapter list), start_at.py (where chapter N is in one)
  adapters/                # layer 3: one folder per technology
    persistence/sqlite/    # the only SQL: repositories, migrations/, legacy import + recovery, legacy view,
                           #   url_backfill.py
    storage/datadir/       # section JSON + legacy text/MP3 reader on the data dir
    sources/               # fetchers, base class, sites/ (one module per site), registry
    documents/             # uploaded files: one reader per kind (epub, mobi, pdf/), registry. PDF needs
                           #   PyMuPDF (AGPL-3.0); without it the server runs and leaves PDF out. Scans need
                           #   eng.traineddata (tesseract-ocr/tessdata_fast, 4 MB) in uploads.pdf.ocr_data
    translation/vllm/      # vLLM: HTTP engine, WSL server (sleep/wake), token-block plugin
    tts/                   # kokoro.py (sentence by sentence), kokoro_voices.py (the list of its voices)
    voice_effects/         # effects copied from CALVIN's voice workbench, and reading its voice files
    audio/                 # assemble (concatenation, normalising, MP3), mp3_in_mp4 (the header that makes seeking exact)
    gpu/nvidia_smi.py      # device VRAM readings
    identity/tailscale.py  # user id from the Tailscale header
  apps/                    # layer 4: entry points
    server/                # FastAPI: compat routes (today's /api, /internal), /api/v2 (routes/v2/,
                           #   docs/api/v2.md), /internal/v1, worker control, acquire pool (with skipped chapters), removed chapters, uploads, book covers, titles, scans, startup
                           #   checks; python -m readaloud.apps.server
    worker/                # long-poll worker: translate pool, render loops (worker.render_loops),
                           #   engine manager, control loop;
                           #   python -m readaloud.apps.worker
    cli/                   # migrate (--create), backfill_urls, migration_report, db_digest,
                           #   verify_legacy_text, gaming, voice_previews, voices (your own)
scripts/                   # recover_orphan_chapters.py (current app), gaming.bat, older one-offs
bench/                     # regress/ (regression runner), rehearsal/ (dress rehearsal, gaming test,
                           #   render loops, Kokoro threads, PWA reorder check), sources/ (fixture
                           #   recorder, acquire check, URL backfill check)
docs/                      # api/v2.md, restructure/ (proposal, CUTOVER.md, recovery), figures/
app/                       # the current app (production)
  main.py              # FastAPI entry point
  config.py            # Pydantic settings loaded from config.yaml
  models.py            # Request/response schemas
  database.py          # SQLite via aiosqlite
  api/
    novels.py          # Novel CRUD + pipeline triggers
    chapters.py        # Chapter listing, audio streaming, re-process-TTS
    jobs.py            # Job status and progress
    replacements.py    # User find/replace rules (pre + post translation)
    settings.py        # Voice list and selection (its preview route is replaced in readaloud/)
    websocket.py       # Real-time job updates
  pipeline/
    scraper.py         # Multi-site web scraper
    translator.py      # Qwen 2.5 translation with OpenCC + Opus-MT fallback
    tts.py             # Kokoro TTS engine + chapter audio generation
    audio_processing.py # FFmpeg: MP3 conversion, speed adjust, duration
    tasks.py           # Celery tasks: full pipeline, scrape, translate, TTS
  utils/
    chinese_detect.py
    replacements.py    # Apply pre/post rules + stable rule-set hash
web/                   # The redesigned frontend, in progress (plain ES modules, no build step)
  css/                 # tokens.css (all colors and type), base, parts, screens
  js/                  # api.js (the only file that calls the server), player/, parts/, screens/
pwa/                   # Vanilla PWA frontend (HTML/CSS/JS, Service Worker)
data/                  # Runtime data (novels, SQLite DB)
config.yaml
docker-compose.yml     # Redis only (app runs on host for GPU access)
start.py               # One-command launcher (Redis + Celery + FastAPI)
```

## Tests

```bash
pytest tests/
```

Before an update of the server, run them with its SQLite version (3.45.1, as in Ubuntu 24.04's own Python; `python -c "import sqlite3; print(sqlite3.sqlite_version)"`
tells yours). Newer versions accept queries that it refuses (DESIGN_LOG D36).

- `tests/characterization/`: golden snapshots of every current API route (phase 0).
- `tests/compat/`: the same tests run against the new app on a migrated copy of the fixture;
  intended differences are listed in `tests/compat/README.md`.
- `tests/unit/`: the new code, by layer (base, contracts, core, persistence, storage, sources).
  Site adapter tests read recorded pages from `tests/fixtures/sources/` (gitignored; record
  them with `python -m bench.sources.record_fixtures`) and skip when they are missing.
- `python -m bench.regress`: the translation regression set (see `bench/regress/`).

The translator has a comprehensive test suite (`tests/test_translator.py`). Scraper and TTS tests exist but are minimal.
