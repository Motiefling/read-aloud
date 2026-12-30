# Characterization tests (phase 0a)

These record what every current API route returns **today**, so the compatibility
layer built during the restructure can be checked against real responses. They
describe current behavior, quirks and bugs included. They are not a spec: a
snapshot that records a bug stays the expected output until someone decides to
change that behavior on purpose (and regenerates the snapshot in the same change).

## Running

```
python -m pytest tests/characterization          # check against the golden snapshots
CHAR_UPDATE=1 python -m pytest tests/characterization   # rewrite snapshots after an intended change
```

## How it works

- **Isolation.** Each test gets its own temporary data dir and SQLite database. The
  schema comes from the app's own `init_db()`; `fixture_data.py` seeds 3 novels (one
  with 45 chapters across every status), dummy `.zh.txt`/`.en.txt`/`.mp3` files, tags,
  private and shared notes, global and per-novel rules, playback state, listened
  chapters, user settings, jobs and queue positions. `conftest.py` patches the app's
  paths per test and asserts they point inside the temp dir before the app starts.
- **Startup runs for real.** `TestClient` runs the app's lifespan, which rewrites some
  rows (interrupted jobs, active novels). `test_startup_rewrites_state` snapshots that.
  Rows the tests need after startup (a running job, an active novel) are seeded after it.
- **Identities.** Routes that read the `Tailscale-User-Login` header are called as
  `anonymous` (no header, so the app's `local` user), `user_a` and `user_b`.
- **Stubs instead of side effects.** Redis queue wake-ups, background scrapes, update
  checks and Kokoro voice previews are replaced by recorders. The snapshot shows what
  the app asked for (`queue_wakeups`, `background_tasks`). Voice selection writes
  `config.yaml` under a temporary BASE_DIR.
- **Snapshots** (`snapshots/<test>.json`) list each request (route template, identity,
  status, body), then `db_changes` (rows added, removed and changed, compared with the
  state just before the test's first request) and `file_changes` in the data dir.
  Generated UUIDs become `<uuid-N>` by first appearance; timestamps the app writes
  become `<now>` (seeded timestamps are all 2025 and kept).
- `test_zz_route_coverage.py` fails if any `/api`, `/internal` or `/ws` route is missing
  from every snapshot.

Current-behavior bugs and quirks these snapshots record are listed in
`RESTRUCTURE_PROGRESS.md` (repo root) under "Current-behavior bugs found".
