# read-aloud: notes for Claude Code

read-aloud turns web novels (currently Chinese web novels) into English audiobooks: it
fetches chapters from supported sites, translates them with a local LLM, narrates them with
Kokoro TTS, and serves the results to a PWA. Port designed the architecture and owns it;
Alan administers the server and deployment and contributes features.

Read the relevant parts of these before non-trivial work:
- `README.md`: setup, configuration, the server/worker split
- `DESIGN_LOG.md`: architecture and app decisions, numbered D1, D2, ...
- `PERF_LOG.md`: benchmarks and translation-quality findings, numbered P1, P2, ...
- `docs/restructure/PHASE1_PROPOSAL.md`: the target design (schema, ports, contracts, queue)
- `RESTRUCTURE_PROGRESS.md`: where the restructure stands

## Current state: restructure in progress
The app is being rebuilt as ports and adapters in the `readaloud/` package. The old
`app/` package still runs production until the cutover, then gets removed.
- **Don't build features on `app/`.** New code goes in `readaloud/` and follows the rules
  below. Fixes to `app/` before cutover only if something is broken in production.
- Work on a feature branch. **Never push to `main`** and never merge someone else's
  branch. Open a PR; Port reviews anything touching the core, ports, contracts, schema or
  the decisions listed under "Intentional decisions".
- New feature ideas go on the Trello board ("New Requests") until the cutover is done.

## Environment
- **Worker:** Port's Windows PC with an RTX 5090, running translation (vLLM in WSL2) and
  narration (Kokoro). Don't assume a GPU is available on other machines. The GPU is shared
  with Port's other work: check `nvidia-smi` before GPU runs, and never stop a process you
  didn't start.
- **Server:** the home server rack (Alan). FastAPI, the PWA, the scraper, and the only
  process that writes the SQLite database. Reached over Tailscale.
- **Data:** chapter text and audio live on a shared drive (`server.data_dir`). Real config
  files are gitignored (they hold IPs and paths); `config.yaml.example` is the template.
- **Development data:** never develop or test against production data or the production
  `novels` folder. Use a copy (`dev-data/`, gitignored).
- Files use CRLF line endings. Keep each file's existing line endings when editing.

## Invariants that must never break
- **Only the server writes the database.** The worker reports everything through the
  server's `/internal/*` endpoints.
- **Nothing reaches TTS without passing validation:** no CJK characters, no tone-marked
  pinyin, every source paragraph covered.
- **Nothing is hard-deleted.** Chapters, novels and user data are soft-deleted (hidden)
  so listened marks, notes and rules stay attached. The old app's "Dismiss" and "Cancel"
  hard-deleted untranslated chapters and lost about 1,250 chapters of one novel.
- **The server is only reachable through Tailscale.** User identity comes from the
  `Tailscale-User-Login` header; requests without it are refused in production. Never bind
  new services or dev endpoints (e.g. vLLM's sleep/wake) to a public interface.
- **No novel text or audio in git.** Source chapters are copyrighted; test pages, bench
  chapters and outputs stay gitignored.

## Intentional decisions: check before changing
Each of these was chosen deliberately, usually after measuring the alternative. If a change
seems to need reversing one, stop and ask Port first, and check `PERF_LOG.md` /
`DESIGN_LOG.md` for the reasoning.

| Decision | Why | Before changing |
|---|---|---|
| Translation repetition penalty **1.15** | In HF and vLLM the penalty also applies to the prompt, so it stops Qwen copying the Chinese source. At 1.0, outputs leaked 2,500+ Chinese characters; at 1.05, leftover Chinese appeared in 20 of 30 samples vs 7 at 1.15. | Run `python -m bench.regress` with the change and compare leakage and coverage against the current best |
| **CJK token block** on (a vLLM logits processor) | Makes it impossible for the model to write Chinese characters or tone-marked pinyin. Leakage went to 0. | Its side effect is fluent but wrong guesses for terms the model doesn't know (e.g. 元婴 as "Core Formation" instead of "Nascent Soul"). Fix those with glossary rules, not by removing the block |
| **Numbered 800-character chunks** with per-paragraph retries | Large single-pass chunks made Qwen silently drop paragraphs. The `[n]` numbers are the block ids that validation and read-along rely on | Keep the numbering; chunk size changes need a regression run |
| **No `no_repeat_ngram_size`** | vLLM doesn't support it, and it blocks legitimately repeated phrases (names, titles); the repetition penalty covers looping | n/a |
| Validation thresholds (length band, loop and near-duplicate checks; separator lines and "(To be continued.)" exempt) | Tuned against real failures from regression runs | Add a test case for whatever prompted the change |
| vLLM with **AWQ 4-bit** Qwen 2.5 7B | Fastest tested config (~2,700 tok/s batched), ~5.4 GB of weights, no quality loss found | Model, quantization and sampling live in config; compare with `bench.regress` before switching |
| **Status is calculated, never stored** | The old app's stored counters drifted out of sync. One SQL query computes it, and a test keeps it in line with the Python rules | Optimize the query; don't add stored counters |
| **Content is separate from libraries** (the catalog model) | Works are stored once (deduped by canonical source URL); each user's library entries hold their tags, progress, settings and notes. Two users adding one novel never pay for the GPU work twice. Everyone browses the works visible to them (catalog works plus their own private ones); library entries are each user's personal shelf (DESIGN_LOG D12) | Don't attach user data to works directly. Respect `visibility` (`core/catalog.py`): never show another user's private works |
| **Replacement rules are shared**, recording `created_by` | A rule changes the translation everyone hears; per-user rules would mean per-user translations | Discuss before adding per-user rules |
| **Every stage output records an input hash and a config hash** | So a change (new glossary, new voice) marks exactly what's stale; a voice change re-runs only narration | New stage settings must feed into the config hash |
| **No Celery, no Redis** | Celery only launched one loop, and Redis was only its broker and a wake-up signal. The worker long-polls the server | Don't add a message broker without discussion |
| **Leases with timeouts** on jobs | A crashed worker's jobs return to the queue instead of getting stuck | Keep jobs leasable and idempotent |
| Old tables kept as `legacy_*` | Needed for rollback until the post-cutover window closes | Don't drop them until Port says so |
| **Gaming mode** pauses translation and narration | The GPU is shared with games and other models; vLLM sleeps (frees ~18 GB) and wakes in ~1 s | n/a |

## Architecture rules
The goal is loosely coupled components: each part can be changed on its own and reused
elsewhere (the translator without the scraper, a new TTS engine without touching the
pipeline).

Imports only point **down** these layers, never up or sideways:
1. `readaloud/base` and `readaloud/contracts`: config, domain models, the versioned
   server-worker message types. Import nothing else from the project.
2. `readaloud/core`: domain rules and pipeline logic (stages, queue, validation, rules),
   written against the ports in `core/ports` only.
3. `readaloud/adapters`: one module per technology (persistence, sources, translation,
   tts, storage, identity, gpu, audio). Adapters never import each other.
4. `readaloud/apps`: entry points (server, worker, cli) that wire adapters into the core.
   `bench/` counts as an app.

- **The core never names a technology.** It knows nothing about vLLM, Kokoro, SQLite,
  FastAPI or any website; it talks to ports.
- **All SQL lives in the persistence adapter.** No queries in routes or the core.
- **Server-worker messages are defined once in `contracts/`** and versioned. No loose
  dicts. Changing a message means a version bump; ask Port first.
- **Settings flow through config.** Don't hardcode model ids, URLs, selectors, paths or
  thresholds.
- **Features depend on declared capabilities, never on names.** A site declares e.g.
  `needs_browser`; a translation engine declares e.g. `supports_token_block`. Without a
  capability, the feature degrades clearly (disabled with a message), never silently and
  never by crashing. No `if domain == ...` or `if model == ...` branches.
- One job per module; a file growing past ~300 lines or doing several jobs should be split.
  Group related files in folders. Names say what a thing does.
- Ask before adding dependencies, changing the schema, or refactoring outside your feature.

## Adding a feature
1. **Find the seam first.** Most features are one of: a new adapter (a site, a file
   format, an engine), a new stage setting, a new library-entry field, a new API route on
   top of existing core functions. If a feature seems to need special cases threaded
   through existing code, step back and look for the seam, or ask.
2. **Say where things will go** (files, folders, which layer) before creating them.
3. **Don't close doors.** The planned directions below should stay possible. If a change
   would make one harder, flag it.
4. **Don't over-build either.** Add a new port or abstraction only when there's a second
   real implementation in sight. A feature that needs one adapter doesn't need a framework.
5. **Data changes go through migrations:** a new numbered migration, tested on a copy of
   dev data, never an `ALTER TABLE` at startup.
6. **Test it.** Unit tests for the core logic; the characterization/compat snapshots stay
   green unless a change deliberately alters behavior (then regenerate only the affected
   snapshots and say why). Translation, chunking, prompt or sampling changes need a
   `bench.regress` run compared against the current best.
7. **Log it.** A dated entry in `DESIGN_LOG.md` (app and architecture) or `PERF_LOG.md`
   (anything affecting speed or output quality), with what changed, why, and real numbers.
   Keep the README's layout section current when files move.

## Planned directions (don't build unprompted, don't block)
- **Accounts:** Tailscale identity now; real accounts possible later as a second identity
  adapter. Libraries are already per user.
- **More sources:** AO3, uploaded EPUB/MOBI/PDF. Every source normalizes into the same
  document model (work, sections, numbered blocks); translation is skipped when the source
  is already in the target language. Port's PDF Reader project is the reference for file
  extraction.
- **Voice presets:** a versioned format (voice mix weights plus a post-processing chain)
  shared with Port's CALVIN project. The TTS port takes a preset, not a voice name.
- **Read-along highlighting:** every render writes a sentence-level timing file next to its
  audio. Keep block ids stable from source through translation to audio.
- **Glossary:** pinned translations for recurring terms, fed by logging where the token
  block overrode the model's first choice.
- **Catalog model:** everyone can browse all works visible to them (catalog works plus their own
  private ones); each user's library entries are their personal shelf. Works from web sources
  default to `catalog`; uploads and AO3 stories default to `private`, with a toggle to share. Features must
  respect `visibility` and never show another user's private works.
- **Frontend redesign** against a documented `/api/v2`. The current PWA keeps working
  through a compatibility layer until then.

## Testing
- Unit and compatibility tests: `python -m pytest tests/`
- Real-data smoke test (on a dev copy): `python -m tests.characterization.smoke_real_data`
- Translation regression: `python -m bench.regress run|compare|list`
- Say which tests ran before calling work done.

## Logs and figures
Every experiment, decision or meaningful change gets a dated entry in the Timeline of
`DESIGN_LOG.md` or `PERF_LOG.md` (work that's part of both gets an entry in each, linked
both ways):
- Each entry: the question (or what was built and why), the reasoning, what changed,
  results with real numbers, and problems or dead ends. Report negative and null results
  too.
- Keep each log's Current state and open items up to date. Design items are numbered D1,
  D2, ...; perf open questions P1, P2, .... Mark items resolved; never renumber.
- The regression set is small (10 chapters, a few seeds per config) and some failures are
  rare (about one in a few dozen chunks). Say so rather than over-reading small
  differences.
- Charts are PNGs in `docs/figures/`, generated by `docs/figures/make_figures.py` from saved
  results only, never hand-typed numbers, so they can be regenerated. Embed them in the
  log entry with a one-line caption; use Markdown tables for exact numbers.

## Working on this project
- Explain the why behind changes, not just the what, and keep PR descriptions short and
  specific.
- When unsure whether something touches the architecture or one of the intentional
  decisions above, ask Port before building it.
- Gaming mode: `scripts\gaming.bat on|off|auto|status` on the worker PC.
