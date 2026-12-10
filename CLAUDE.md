# read-aloud: notes for Claude Code

read-aloud turns Chinese web novels into English audiobooks: it scrapes chapters from
supported sites, translates them with a local LLM, narrates them with Kokoro TTS, and serves
the results to a PWA. `README.md` has setup, configuration and the server/worker split.
Benchmark reports (`perf_*.md`, local only) and the two logs (see "The two logs" below)
hold the measurements and decisions. Read the relevant parts before starting non-trivial
work.

## Status: restructure in progress
The current code predates the architecture rules below. Port is restructuring it into
ports and adapters, together with the performance work (vLLM, batched translation, TTS as
its own stage). Until that lands:
- Work on feature branches. **Never push to `main`** without Port's go-ahead; Alan also
  contributes, and in-flight work on the old structure will conflict with the restructure.
- New code follows the rules below even where the surrounding code doesn't.
- Known violations (don't add new ones; if a change seems to need one, stop and ask):
  - `app/pipeline/scraper.py`: ~20 `if domain == ...` branches across six functions.
    Should become one adapter per site.
  - Raw SQL in route handlers (`app/api/*`), `app/scrape_worker.py` and `app/main.py`.
    Should live only in the persistence adapter.
  - `app/pipeline/translator.py` is hard-wired to HF Transformers.
  - `dispatcher_loop` in `app/pipeline/tasks.py` mixes orchestration, error recording,
    title translation and rule caching, and reads global `settings` directly.
  - `pwa/app.js` is one ~3,000-line file.

## Environment
- **Worker:** Port's Windows PC, one RTX 5090 (32 GB VRAM), torch with CUDA
  12.8. Uses the project venv (see README). vLLM runs in WSL2 Ubuntu.
- **Server:** the home server rack (Alan administers it). Runs FastAPI, the PWA, Redis and
  the scraper, and owns the SQLite database. Reached over Tailscale.
- `server.data_dir` is a shared network drive (`N:` on the worker). Real config files
  (`config.yaml`, `config.server.yaml`, `config.worker.yaml`) are gitignored because they
  hold IPs and paths; `config.yaml.example` is the template. Select one with
  `READ_ALOUD_CONFIG`.
- The GPU is shared with Port's other work (CALVIN, games). Before any GPU
  run, check `nvidia-smi` and ask before stopping anything you didn't start. Stop
  whatever you started when you're done and confirm the VRAM is freed.
- Files use CRLF line endings. Keep each file's existing line endings when editing.

## Invariants that must never break
- **Only the server writes the database.** The worker reports everything through the
  server's `/internal/*` endpoints and never opens SQLite directly.
- **Nothing reaches TTS without passing validation:** no CJK characters, no tone-marked
  pinyin, and no dropped content (a chunk's output must cover its source paragraphs).
  Kokoro can't read Chinese and silently produces nothing for it, and Alan hears dropped
  paragraphs as skipped story.
- **The server is only reachable through Tailscale.** User identity comes from the
  `Tailscale-User-Login` header and is trusted as-is, and `/internal/*` has no auth.
  Never bind new services or dev endpoints (e.g. vLLM's sleep/wake endpoints) to a
  public interface; use localhost or the tailnet.
- **No novel text or audio in git.** Source chapters are copyrighted; bench chapter copies,
  outputs and review packs stay gitignored.

## Architecture rules
The goal is loosely coupled components: each part can be changed on its own and reused
elsewhere (e.g. the translator without the scraper, a new TTS engine without touching the
pipeline).

Imports only point **down** these layers, never up or sideways into a higher one:
1. base: config, domain models, shared message types
2. core: pipeline logic and domain rules (chapter lifecycle, queue order, validation,
   glossary/replacement rules), written against ports only
3. adapters: persistence (SQLite), translation engines, TTS engines, sources (site
   scrapers), storage, queue
4. apps: API server, worker, CLI tools, bench

- One job per module; small files are fine. Put shared constants in a low-level module
  rather than importing them from a higher package.
- Settings flow through config. Don't hardcode model ids, URLs, selectors, paths or
  thresholds.
- Ask before adding dependencies or doing large refactors outside the agreed restructure.

### Ports and adapters
- **The core** knows nothing about HF, vLLM, Kokoro, SQLite, Redis, FastAPI or any
  particular website. It works through **ports** (interfaces) and consumes and produces
  **defined message types**.
- **Adapters** plug real technology into those ports. Each is its own module, and adapters
  never depend on each other:

  | Port | Adapters (current or planned) |
  |---|---|
  | Source (where chapters come from) | one module per site (funs.me, dxmwx.org, ttkan.co, piaotia.com, ixdzs8.com) |
  | Translation engine | vLLM (production), HF Transformers (reference) |
  | TTS engine | Kokoro |
  | Repository (novels, chapters, users, notes) | SQLite |
  | Text and audio storage | shared data dir |
  | Work queue | server queue + `/internal` lease API |
  | Clients | PWA |

- The server and worker run on different machines, so their **messages over `/internal`
  are defined once, in a shared module, and versioned**. Both sides import those types;
  no loose dicts.
- New sources, engines and outputs are added as **new adapters**, never threaded into the
  core or into another adapter. Removing or swapping one must not break anything else.

### Swappable engines and models
- Everything model-specific lives in that model's config: id, quantization, prompt
  template, sampling settings, token-block list, chunk size. Nothing outside it is tied to
  a particular model.
- Features depend on **declared capabilities**, never on names. A site declares e.g.
  `needs_browser`, `has_toc`, `paginated_chapters`; a translation engine declares e.g.
  `supports_batching`, `supports_token_block`; a TTS engine declares its languages and
  voices. Without a capability the feature degrades gracefully: disabled with a clear
  message, never crashing, never silently doing something else.

### Organization (code and frontend)
Port wants the project neatly organized, with every part easy to find, change and reuse.
- Split by **concern**, not by device or variant: one frontend that adapts to screen size,
  not a separate mobile version.
- Group related files in a folder once there are a few of them; don't let one folder or
  one file become a junk drawer. A file that keeps growing past ~300 lines or doing
  several jobs is a sign to split it.
- New features go in new modules that plug into existing seams rather than threading
  special cases through existing code.
- Names say what a thing does. Keep the README's layout section current when files move.
- Before adding or moving files, say where things will go and why, briefly.

## Testing
- Unit tests: `python -m pytest tests/` (coverage is thin; add tests with new code).
- **Translation regression set:** `bench/` holds a fixed set of 10 chapters chosen to
  include known failure cases (pinyin, Chinese leakage, long chunked chapters). Re-run it
  before and after any change to translation, chunking, prompts or sampling, and compare
  leakage, length ratio and paragraph coverage against the previous run.
- Run the relevant tests before calling work done, and say which ones ran.

## The two logs
Every experiment, decision or meaningful change gets a dated entry in one of two logs in
the project root (create them on first use):

| Log | Gets | For example |
|---|---|---|
| `PERF_LOG.md` | Anything that affects speed or output quality: benchmarks, model/engine/quantization comparisons, prompts, sampling, chunking, token blocks, translation-quality findings | the engine benchmark, the repetition-penalty finding, a new glossary approach |
| `DESIGN_LOG.md` | The app and its architecture: structure, API, data model, UI, users, deployment, scraping behavior | the ports-and-adapters restructure, per-user libraries, a new site adapter |

Gray areas: work that is part of both gets an entry in each log, linked both ways. When in
doubt, ask.

Each entry goes in the log's Timeline: the question (or what was built and why), the
reasoning, what changed, results with real numbers, and problems or dead ends. Keep each
log's Current state and open items up to date. Number design-log items D1, D2, ... and
perf open questions P1, P2, ...; mark items resolved, never renumber.
- Report negative and null results too.
- The regression set is small (10 chapters; a few seeds per config), and failures like
  switching to Chinese happen roughly once per few dozen chunks. Say so rather than
  over-reading small differences.

### Figures and tables
Port is a visual learner and uses the figures in her own write-ups, so every experiment
gets visualizations, not just numbers.
- Charts are PNGs in `docs/figures/`, generated by `docs/figures/make_figures.py` from saved
  results only (never hand-typed numbers), so they can be regenerated. Add a function
  there for each new figure and re-run it when results change.
- Embed them in the log entry that reports the result, with a one-line caption saying
  what to look at. Use Markdown tables for exact numbers.
- Show uncertainty (spread across seeds or chapters) and label values directly on charts.
- Load the `dataviz` skill before making charts and follow its colour rules. Look at each
  rendered figure before calling it done.

## Unattended runs: surviving usage limits
Port often leaves long runs going overnight. If her usage limit is reached, the session stops
and can't notice or resume by itself, so set this up BEFORE starting any long unattended run:
- **Checkpoint as you go.** Keep a small progress file for the run (what's done, what's next,
  where outputs are) and commit after each part, so any fresh or resumed session can pick up
  exactly where work stopped, without redoing finished parts.
- **Schedule your own wake-ups.** If this Claude Code setup offers a way to schedule a future
  prompt to this session, schedule a recurring "continue the run from the checkpoint file;
  if everything is done, stop" every hour or so for the expected duration.
- **Otherwise, set up an external restart** with Port's OK: e.g. a Windows Task Scheduler job
  that resumes this session headless (`claude --resume <session> -p "..."`) on the same
  schedule. Guard against double runs with a heartbeat file the working session updates.
- If neither is possible, say so at the start of the run, so Port knows to resume it by hand.
- Remove scheduled wake-ups when the run is finished.

## Expansion directions
Port is collecting ideas for where read-aloud goes next; they decide which ports and
capabilities are worth building. Don't build them unprompted, but when touching nearby
code, don't close these doors, and flag anything that would.
- **User accounts with separate libraries.** Identity is a port: Tailscale login is the
  first adapter, real accounts may come later. The core only sees a user id. Content
  (works, chapters, translations, audio) is stored once and shared; each user's library
  (shelf, progress, settings, notes) is separate, so two users adding the same work
  don't pay for the GPU work twice.
- **More sources and formats:** AO3 fanfiction, uploaded EPUB/MOBI/PDF (including
  scholarly PDFs), not just Chinese web novels. Every source adapter normalizes into one
  document model (work, sections, numbered blocks). Translation is an optional stage,
  run only when the source language differs from the target; language is a parameter,
  never assumed to be Chinese.
  **Reference implementation for upload adapters:** Port's PDF Reader project
  (in Port's projects folder). Its extraction and cleaning
  pipeline (`pdfreader/extract.py`, `epub.py`, `mobi.py`, `ocr.py`, `textprep.py`,
  `htmltext.py`) was refined against many real scholarly PDFs: running heads, footnotes,
  citations, reference lists, multi-column layouts, OCR noise. Port it rather than
  rewriting it, split into modules by job, and keep its README's reasoning for each
  heuristic. Its `check_corpus.py` / `inspect.py` coverage checks are the model for
  read-aloud's "no dropped content" validation, and its `test docs/` corpus joins the
  regression set (keep the documents themselves out of git).
- **Voice presets shared with CALVIN.** A preset is a versioned data format (voice mix
  weights plus a post-processing chain) that both projects read. The TTS port takes a
  preset, not a voice name.
- **Read-along highlighting:** a collapsible panel showing the text (or the original
  PDF page) with the current block highlighted as it's read. Blocks keep stable ids from
  source through translation to audio, and every audio render writes an alignment file
  (block id to time range) next to the audio, so read-along never needs a re-render.
- **Frontend redesign,** as its own project after the backend restructure, built against
  a clean, documented API.

## Working with Port and Alan
Port designed read-aloud and is a CS graduate and MSAI student; she learns best from
concrete examples, analogies and diagrams, so explain findings that way, and explain the
why behind changes, not just the what. Alan is the main listener and a contributor: his
judgment on translation quality is the one that counts.
