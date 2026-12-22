# inst-scanner — agent notes

> **Read the charter first:** `OSPREY_GOALS.md` in keithodonohue94-ops/insider-scanner. It sets the goals and standing
> rules for all three Osprey services and wins over anything here. The full system map (services, tabs, Radar, Brief,
> archive, plans and limits) is insider-scanner's `CLAUDE.md`. The backlog lives in insider-scanner GitHub issues.
> This file is a map of the code, not a plan — check claims against the code before relying on them.

## What this service is
Flask app (`app.py`, gunicorn with 2 workers) on Render as **inst-scanner**, custom domain `inst.ospreysignals.com`
(behind Cloudflare). osprey.html calls it on `https://inst-scanner-z39e.onrender.com` directly, so browser traffic
bypasses the CDN. Backs the Institutional Activity tab and the Radar's institutional (13F) source.

- `holdings.py` — the full-portfolio 13F store: every tracked manager's whole 13F per quarter (`inst_filings`,
  `inst_positions`), CUSIP↔ticker map (`ticker_cusip`), quarter-over-quarter changes, manager tiers, corporate actions
  (splits, CUSIP changes, merger flag, filings reported in thousands). `GET /api/holdings` is what the tab and Radar read.
  History (insider-scanner #122, Dec 14 2026): every ingested 13F is **kept** (the ingest used to prune each manager to
  its latest 3 quarters). `QUARTERS_TO_KEEP` (3) now only sets how many quarters the ingest fetches and what
  `holdings_view` reads: `window_filings()` = per manager its newest 3 filings, plus the requested `period` and the 2
  before it. "Latest" and the default period (what the Radar reads) give the same answer as the old pruned store; an
  older requested quarter now gets its real prior quarter instead of "New filer"; positions loaded stay bounded. Store
  size per quarter (counts only): public `GET /api/stats` → `store` (`filings_by_period`, `positions_by_period` =
  parsed positions, `positions_mb` on Postgres), so agents can size it without a login.
  Test: `tests/keep_history_test.py`.
  It has its own SEC getter (`sec_get`) and uses `FMP_API_KEY` (FMP profile, splits, index constituents) for the
  CUSIP map — that key is shared with the other two services under FMP's 750 calls/min limit.
- `fmp_meter.py` — the **same file** as in insider-scanner and fund-scanner (change all three; insider-scanner #29).
  Every FMP call goes through `holdings._fmp` → `fmp_meter.get`: counted by job (`daily_13f_ingest`) or route
  (`route:<path>`), 429 back-off + retries. Throttle **120/min** per process (`INST_FMP_RATE_PER_MIN`; the other two
  apps take 300 each, ≈720 in all; each of the 2 workers has its own bucket, but bulk calls only come from the worker
  holding the ingest lock). `_fmp` returns None on failure (non-200, FMP's "Error Message" body, network error; only the
  error type is logged, never the URL with the key); callers retry next run instead of storing an empty answer, and
  stop after 5 failures in a row so a 429 storm can't stall the SEC ingest. Empty-CUSIP rows are re-checked after 7
  days. S&P 500 / Nasdaq 100 constituents are cached 24 h per worker. Counts: `GET /api/stats` → `fmp` (public like
  the rest of /api/stats; totals for the worker that answered, `pid`; no keys or tickers). Each worker's daily totals are persisted to
  `fmp_daily` (`fmp_meter.persist_to` in app.py; summed on osprey-markets `/api/jobs/status` → `fmp.history`; #29, Dec 8 2026).
- `scanner.py` — the older per-universe EDGAR scan (`/api/results`, `/api/scan`, `/api/poll`, backfills). SEC requests
  go through `_sec_get` with `SEC_USER_AGENT` and a 0.5 s delay.
- `db.py` — Postgres (osprey-db via `DATABASE_URL`) for the scan cache and custom universes; no DB when it's unset.
  `holdings.py` falls back to SQLite at `INST_SQLITE_PATH` for local runs and tests.

## Startup and scheduled jobs
- `_startup()` runs lazily on the first request in each worker: DB init, custom universes, 13F tables (an empty store
  starts the first ingest in a thread), then APScheduler (UTC).
- `daily_13f_ingest`: **10:00 and 23:00 UTC** (5–6am and 6–7pm ET). Only new filings are downloaded; an advisory lock
  stops the second worker running it twice. Merging to main redeploys and kills a running ingest, so avoid merging in
  the hour after those times as well as the windows in the builder's prompt.
- Tracking (insider-scanner #82): the ingest is wrapped by `job_runs.tracked` (`job_runs.py`, the SAME file as
  fund-scanner's): one `job_runs` row per run in osprey-db with `service = 'inst-scanner'` (ok / error / `skipped` when
  the other worker holds the advisory lock), a `_startup` row per worker boot, and the cron schedule in `job_schedules`
  (written when the lazy `_startup()` starts the scheduler). osprey-markets' hourly `job_check` marks killed / missed
  runs and emails failures (`/api/jobs/status` → `services.inst-scanner`). By hand: `daily_13f_ingest_manual`
  (`POST /api/ingest`), `daily_13f_ingest_initial` (empty store). Test: `tests/job_runs_test.py`.
  The scheduler only starts on a worker's first request, so if no request reaches inst-scanner after a deploy before
  10:10 / 23:10 UTC, `daily_13f_ingest` is reported missed (a true signal: it didn't run).

## Auth
- `check_auth` (before_request) needs the Osprey login token on every `/api/*` route except `PUBLIC_PATHS`
  (`/api/health`, `/api/version`, `/api/stats`); `tests/auth_routes_test.py` enforces it. The old debug routes
  (`db-check`, `reset-baseline` — a POST that deletes rows —, `verify-ciks`, `test-institution`) need the token since
  insider-scanner #44. Don't add to the public list without a reason in the PR.
- Secrets (`OSPREY_PASSWORD`, `OSPREY_SECRET`, `DATABASE_URL`, `FMP_API_KEY`, `SEC_USER_AGENT`) live in Render env vars
  (env group "Osprey") only.
- Read-only agent key (insider-scanner #33 / #159 item 6, Dec 22 2026): `AGENT_READ_KEY` (same env var as the other two
  services), accepted ONLY for GET on `AGENT_READ_PATHS` = `/api/holdings` (with the agent key `universe_tickers(fetch=False)`:
  never an FMP constituents call, only stored / cached lists) and `/api/ingest` (status). Any other method or path with
  the key → 403; unset or shorter than 16 characters never matches. Test: `tests/auth_routes_test.py`.

## Deploy check
- `GET /api/version` (public, `no-store`) returns `{service, commit, started_at}`: `commit` = Render's
  `RENDER_GIT_COMMIT`, `started_at` = process start of the worker that answered (deploy or restart).
- `GET /api/health` returns `{status, timestamp, db}`.

## Tests
Run each file directly: `python tests/<file>.py` for every file in `tests/` (offline, temp SQLite).
There is no CI workflow in this repo yet (insider-scanner and fund-scanner have one).
