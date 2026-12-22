"""
inst-scanner/app.py
Flask backend for the Osprey Institutional tab.

Endpoints:
  GET  /api/health                                   — health check
  GET  /api/version                                  — deploy check (commit SHA + process start; public, no-store)
  GET  /api/stats                                    — cache status
  GET  /api/results?universe=portfolio&days=90       — cached filings
  POST /api/scan  {"universe":"portfolio","days":90} — trigger async re-scan
  GET  /api/poll?universe=portfolio&days=90          — poll scan progress
  POST /api/backfill                                 — 90-day backfill all universes
"""

import threading
import time
import logging
import hmac
import hashlib
import os
from datetime import datetime, timedelta, timezone

from flask import Flask, jsonify, request
from flask_cors import CORS
from apscheduler.schedulers.background import BackgroundScheduler

from scanner import scan_tickers, backfill_prior_holdings, UNIVERSES as _BASE_UNIVERSES
import scanner
import db
import holdings
import fmp_meter
import job_runs   # insider-scanner #82: one job_runs row per scheduled run (shared osprey-db)

# Mutable universe registry — starts from scanner.py defaults, then
# custom universes loaded from DB (and synced from the frontend) are merged in.
UNIVERSES: dict = dict(_BASE_UNIVERSES)

# ── Setup ─────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

app = Flask(__name__)
CORS(app)


# ── Job tracking (insider-scanner #82) ────────────────────────────────────────
# Runs, process starts and schedules go to job_runs / job_schedules in osprey-db (SQLite locally), where
# osprey-markets' hourly job_check marks killed / missed runs and emails failures. Each gunicorn worker is a process
# that can run the scheduler, so each records its start when it boots.
def _job_db():
    if holdings._USE_PG:
        return holdings.psycopg2.connect(holdings.DATABASE_URL, connect_timeout=10)   # never hang a worker's boot
    import sqlite3
    return sqlite3.connect(holdings.SQLITE_PATH)


if job_runs.configure("inst-scanner", _job_db, holdings._USE_PG):
    job_runs.record_startup()
# #29: daily FMP totals per worker go to fmp_daily, so they survive deploys (read on osprey-markets /api/jobs/status)
fmp_meter.persist_to("inst-scanner", _job_db, holdings._USE_PG)

# ── Auth ──────────────────────────────────────────────────────────────────────
_OSPREY_SECRET   = os.environ.get("OSPREY_SECRET",   "osprey-secret-change-me")
_OSPREY_PASSWORD = os.environ.get("OSPREY_PASSWORD",  "changeme")

def _make_token(password: str) -> str:
    return hmac.new(_OSPREY_SECRET.encode(), password.encode(), hashlib.sha256).hexdigest()

_VALID_TOKEN = _make_token(_OSPREY_PASSWORD)

# Every /api/ route needs the Osprey login token except these (tests/auth_routes_test.py enforces it).
# /api/version: deploy check (commit SHA + start time only). /api/stats: cache status; the page sends the token anyway.
# The old debug routes (db-check, reset-baseline, verify-ciks, test-institution) need the token since insider-scanner #44.
PUBLIC_PATHS = frozenset({"/api/health", "/api/version", "/api/stats"})

# Read-only agent key (insider-scanner #33; here since #159 item 6, Dec 22 2026): env AGENT_READ_KEY, accepted ONLY for
# GET on this allowlist, so agents can judge the Institutional screen on real data. Any other method or path with that
# key -> 403 (not 401). Unset / shorter than 16 characters never matches. Revoke by deleting the env var.
AGENT_READ_PATHS = frozenset({
    "/api/holdings",     # what the Institutional tab and the Radar read: a DB read (with the agent key, never an FMP call)
    "/api/ingest",       # GET only: the ingest state and store counts (POST starts an ingest: refused)
})
_AGENT_KEY_MIN_LEN = 16


def _agent_read_key() -> str:
    return os.environ.get("AGENT_READ_KEY", "").strip()


def _is_agent_key(tok: str) -> bool:
    key = _agent_read_key()
    return len(key) >= _AGENT_KEY_MIN_LEN and hmac.compare_digest(tok.encode(), key.encode())


def _agent_only() -> bool:
    """The caller holds the read-only agent key, not Keith's login token: routes that could call FMP serve stored data."""
    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        return False
    tok = auth[7:]
    return not hmac.compare_digest(tok.encode(), _VALID_TOKEN.encode()) and _is_agent_key(tok)


@app.before_request
def check_auth():
    if request.method == "OPTIONS":
        return None
    fmp_meter.set_thread_label(f"route:{request.path}" if request.path.startswith("/api/") else None)
    if request.path in PUBLIC_PATHS:
        return None
    if request.path.startswith("/api/"):
        auth = request.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            return jsonify({"error": "Unauthorized"}), 401
        tok = auth[7:]
        if hmac.compare_digest(tok.encode(), _VALID_TOKEN.encode()):
            return None
        if _is_agent_key(tok):
            if request.method in ("GET", "HEAD") and request.path in AGENT_READ_PATHS:
                return None
            return jsonify({"error": "Forbidden: read-only agent key"}), 403
        return jsonify({"error": "Unauthorized"}), 401
    return None

# ── Scan state ────────────────────────────────────────────────────────────────
SCANNING: set = set()          # keys currently being scanned; prevents duplicates
_PRIOR_BACKFILL_RUNNING = False

DEFAULT_DAYS = 270
BACKFILL_DAYS = 270         # 270 days covers three full quarters of 13F filings
SCAN_WINDOWS  = [270]       # days lookbacks to pre-cache

SKIP_SCHEDULED = set()   # no universes excluded from scheduled scans


# ── Scanner logic ─────────────────────────────────────────────────────────────

def _cache_key(universe: str, days: int) -> tuple:
    return (universe, days)


def _run_scan(universe_key: str, days: int):
    """Fetch EDGAR filings for one universe/window and persist to DB."""
    key = _cache_key(universe_key, days)
    if key in SCANNING:
        logger.info("Already scanning %s/%dd — skipping", universe_key, days)
        return
    tickers = UNIVERSES.get(universe_key)
    if not tickers:
        logger.warning("Unknown universe: %s", universe_key)
        return

    SCANNING.add(key)
    logger.info(
        "Starting institutional scan: %s (%d tickers, %dd lookback)",
        universe_key, len(tickers), days,
    )
    try:
        results = scan_tickers(tickers, days=days, enrich=True)
        now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        db.save_scan(universe_key, days, now, results)
        logger.info("Done: %s/%dd — %d filings", universe_key, days, len(results))
    except Exception as exc:
        logger.error("Scan error (%s/%dd): %s", universe_key, days, exc)
    finally:
        SCANNING.discard(key)


def _daily_fetch():
    """
    Daily scheduled fetch — runs at 7am EST (12:00 UTC).
    Scans all universes except those in SKIP_SCHEDULED (sp500, ndx100 —
    too many tickers for a daily EDGAR scan).
    """
    to_scan = [k for k in UNIVERSES if k not in SKIP_SCHEDULED]
    logger.info("=== Daily institutional fetch starting (%dd, %d universes) ===",
                BACKFILL_DAYS, len(to_scan))
    for ukey in to_scan:
        _run_scan(ukey, BACKFILL_DAYS)
        time.sleep(5)   # be polite to SEC EDGAR
    logger.info("=== Daily institutional fetch complete ===")


def _run_backfill():
    """Backfill across all scannable universes (excludes SKIP_SCHEDULED)."""
    to_scan = [k for k in UNIVERSES if k not in SKIP_SCHEDULED]
    logger.info("=== Institutional backfill starting (%d universes, %dd) ===",
                len(to_scan), BACKFILL_DAYS)
    for ukey in to_scan:
        _run_scan(ukey, BACKFILL_DAYS)
        time.sleep(5)
    logger.info("=== Institutional backfill complete ===")


# ── API routes ────────────────────────────────────────────────────────────────

# Set once at import: on Render a deploy starts a fresh process, so this is the deploy (or restart) time.
_STARTED_AT = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


@app.route("/api/version")
def version():
    """Public deploy check: which commit is live and when this process started. No other data."""
    resp = jsonify({
        "service":    "inst-scanner",
        "commit":     os.environ.get("RENDER_GIT_COMMIT") or "unknown",   # set by Render on every git deploy
        "started_at": _STARTED_AT,
    })
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/api/health")
def health():
    db_ok = False
    db_rows = 0
    try:
        import psycopg2
        conn = psycopg2.connect(db.DATABASE_URL) if db.DATABASE_URL else None
        if conn:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM inst_scan_cache")
            db_rows = cur.fetchone()[0]
            cur.close()
            conn.close()
            db_ok = True
    except Exception as e:
        logger.warning("Health DB check failed: %s", e)
    return jsonify({
        "status":    "ok",
        "timestamp": _now(),
        "db":        {"connected": db_ok, "cached_rows": db_rows},
    })


@app.route("/api/stats")
def stats():
    scan_stats = db.load_scan_stats()
    last_scan = scan_stats[0] if scan_stats else None   # already sorted DESC by scanned_at
    return jsonify({
        "status":                 "ok",
        "last_scan":              last_scan,
        "cached":                 scan_stats,
        "scanning":               [{"universe": k[0], "days": k[1]} for k in SCANNING],
        "universes":              list(UNIVERSES.keys()),
        "prior_backfill_running": _PRIOR_BACKFILL_RUNNING,
        "fmp":                    _fmp_summary(),
        "store":                  _store_sizes(),
    })


def _store_sizes() -> dict:
    """13F store size per quarter (insider-scanner #122): counts and MB only, public so agents can size the
    never-pruned store (no tickers, managers or holdings)."""
    try:
        return holdings.store_sizes()
    except Exception as e:                       # empty store / no DB: never break the status route
        return {"error": type(e).__name__}


def _fmp_summary() -> dict:
    """FMP call counts for this worker process (insider-scanner #29): totals only, no keys or tickers. Each gunicorn
    worker counts its own calls; the ingest runs in one of them (advisory lock), so read `pid` with the numbers."""
    try:
        s = fmp_meter.snapshot()
    except Exception:                            # never let the meter break the status route
        logger.exception("fmp meter snapshot")
        return {"error": "unavailable"}
    t = s.get("today") or {}
    keep = ("day", "total", "http_429", "retried_ok", "gave_up_after_429", "peak_per_minute", "peak_minute",
            "by_job", "throttle")
    return {"today": {k: t[k] for k in keep if k in t}, "rate_per_min": fmp_meter.RATE_PER_MIN,
            "running_jobs": s.get("running_jobs"), "pid": s.get("pid"),
            "previous_days": [{k: d.get(k) for k in ("day", "total", "http_429", "gave_up_after_429",
                                                       "peak_per_minute")} for d in s.get("previous_days", [])]}


@app.route("/api/results")
def results():
    universe = request.args.get("universe", "portfolio")
    days     = int(request.args.get("days", DEFAULT_DAYS))

    # Always read from DB — source of truth. No in-memory cache dependency.
    data = db.load_scan(universe, days)

    if not data:
        return jsonify({
            "status":     "no_data",
            "results":    [],
            "count":      0,
            "scanned_at": None,
            "universe":   universe,
            "days":       days,
        })

    resp = jsonify({
        "status":     "ok",
        "results":    data["results"],
        "count":      data["count"],
        "scanned_at": data["scanned_at"],
        "universe":   universe,
        "days":       days,
    })
    resp.headers['Cache-Control'] = 'public, max-age=86400'
    return resp


@app.route("/api/scan", methods=["POST"])
def trigger_scan():
    body     = request.get_json(silent=True) or {}
    universe = body.get("universe", "portfolio")
    days     = int(body.get("days", DEFAULT_DAYS))
    key      = _cache_key(universe, days)

    if universe not in UNIVERSES:
        return jsonify({"error": f"Unknown universe: {universe}"}), 400

    if key in SCANNING:
        return jsonify({"status": "already_scanning", "universe": universe, "days": days})

    t = threading.Thread(target=_run_scan, args=(universe, days), daemon=True)
    t.start()
    return jsonify({"status": "scanning", "universe": universe, "days": days})


@app.route("/api/poll")
def poll():
    universe = request.args.get("universe", "portfolio")
    days     = int(request.args.get("days", DEFAULT_DAYS))
    key      = _cache_key(universe, days)

    data     = db.load_scan(universe, days)
    scanning = key in SCANNING
    if data:
        return jsonify({
            "ready":      True,
            "scanning":   scanning,
            "results":    data["results"],
            "count":      data["count"],
            "scanned_at": data["scanned_at"],
        })
    return jsonify({"ready": False, "scanning": scanning})


@app.route("/api/universes", methods=["GET"])
def get_universes():
    """Return all custom universes from DB, each with its stable integer id."""
    custom = db.load_custom_universes()
    return jsonify({
        "universes": [
            {"id": u["id"], "key": u["key"], "name": u["name"], "tickers": u["tickers"]}
            for u in custom
        ]
    })


@app.route("/api/universes", methods=["POST"])
def create_universe():
    """Create a new custom universe. Returns {id, key, name}."""
    body    = request.get_json(silent=True) or {}
    key     = body.get("key", "").strip()
    name    = body.get("name", "").strip()
    tickers = body.get("tickers", [])
    if not key or not name:
        return jsonify({"error": "key and name required"}), 400
    new_id = db.create_custom_universe(key, name, tickers)
    UNIVERSES[key] = tickers
    logger.info("Created universe id=%d key=%s", new_id, key)
    return jsonify({"id": new_id, "key": key, "name": name}), 201


@app.route("/api/universes/by-key/<key>", methods=["PUT"])
def upsert_universe_by_key(key):
    """Upsert a universe by key — creates if missing, updates if exists. Returns {id, key}."""
    body    = request.get_json(silent=True) or {}
    name    = body.get("name", key).strip()
    tickers = body.get("tickers", [])
    existing = next((u for u in db.load_custom_universes() if u["key"] == key), None)
    if existing:
        db.update_custom_universe(existing["id"], name, tickers)
        UNIVERSES[key] = tickers
        return jsonify({"id": existing["id"], "key": key, "upserted": "updated"})
    else:
        new_id = db.create_custom_universe(key, name, tickers)
        UNIVERSES[key] = tickers
        return jsonify({"id": new_id, "key": key, "upserted": "created"})


@app.route("/api/universes/<int:universe_id>", methods=["PUT"])
def update_universe(universe_id):
    """Update tickers (and optionally name) for a universe by its id."""
    body    = request.get_json(silent=True) or {}
    name    = body.get("name", "").strip()
    tickers = body.get("tickers")
    if not name or tickers is None:
        return jsonify({"error": "name and tickers required"}), 400
    db.update_custom_universe(universe_id, name, tickers)
    # Keep live UNIVERSES dict in sync (find key by scanning current universes)
    for u in db.load_custom_universes():
        if u["id"] == universe_id:
            UNIVERSES[u["key"]] = tickers
            break
    return jsonify({"updated": universe_id})


@app.route("/api/universes/<int:universe_id>", methods=["DELETE"])
def delete_universe(universe_id):
    """Delete a custom universe by its integer id."""
    # Find the key before deleting so we can clean up UNIVERSES dict
    for u in db.load_custom_universes():
        if u["id"] == universe_id:
            UNIVERSES.pop(u["key"], None)
            break
    db.delete_custom_universe(universe_id)
    return jsonify({"deleted": universe_id})


@app.route("/api/verify-ciks")
def verify_ciks():
    """
    Check every hardcoded institution CIK against EDGAR and return
    the actual entity name. Use this to catch wrong CIK mappings.
    """
    from scanner import TOP_INSTITUTIONS, _sec_get, SUBMISSIONS_BASE, _padded_cik
    results = []
    for display_name, cik in TOP_INSTITUTIONS:
        url = f"{SUBMISSIONS_BASE}/CIK{_padded_cik(cik)}.json"
        resp = _sec_get(url, timeout=10)
        actual_name = None
        if resp and resp.ok:
            try:
                actual_name = resp.json().get("name")
            except Exception:
                pass
        results.append({
            "our_label":   display_name,
            "cik":         cik,
            "actual_name": actual_name,
            "match":       display_name.split()[0].upper() in (actual_name or "").upper(),
        })
    return jsonify(results)


@app.route("/api/test-institution")
def test_institution():
    """
    Diagnostic endpoint — test a single institution end-to-end.
    Usage: /api/test-institution?name=VANGUARD+GROUP&days=270
    Returns raw EFTS hits, filing info, first 5 XML lines, and any matched tickers.
    """
    from scanner import _find_institution_13f, _get_info_table_xml, _parse_holdings, TICKER_NAME_MAP
    name = request.args.get("name", "VANGUARD GROUP")
    days = int(request.args.get("days", 270))
    sample_tickers = {"NVDA", "AAPL", "MSFT", "AMZN", "META", "AMD", "AVGO", "TSLA"}

    start_date = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")

    filing = _find_institution_13f(name, start_date)
    if not filing:
        return jsonify({"institution": name, "filing": None, "error": "No 13F found via EFTS"})

    xml = _get_info_table_xml(filing["cik"], filing["accession"])
    xml_preview = xml[:500] if xml else None
    xml_len = len(xml) if xml else 0

    holdings = _parse_holdings(xml, sample_tickers) if xml else []

    return jsonify({
        "institution": name,
        "filing":      filing,
        "xml_found":   xml is not None,
        "xml_bytes":   xml_len,
        "xml_preview": xml_preview,
        "matched_holdings": holdings,
    })


@app.route("/api/db-check")
def db_check():
    """
    Diagnostic: inspect inst_holdings baseline table.
    Optional ?ticker=CRDO to filter by ticker.
    Returns period distribution + sample rows.
    """
    ticker = request.args.get("ticker", "").upper() or None
    if not db._USE_PG:
        return jsonify({"error": "No DB connected"})
    try:
        import psycopg2.extras
        conn = db._conn()
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)

        # Period distribution
        cur.execute("SELECT period, COUNT(*) as cnt FROM inst_holdings GROUP BY period ORDER BY period")
        periods = [{"period": r["period"], "count": r["cnt"]} for r in cur.fetchall()]

        # Total rows
        cur.execute("SELECT COUNT(*) FROM inst_holdings")
        total = cur.fetchone()[0]

        # Sample rows (filtered by ticker if provided)
        if ticker:
            cur.execute("""
                SELECT institution_cik, ticker, shares, value_k, period, filed_date, updated_at
                FROM inst_holdings WHERE ticker = %s ORDER BY institution_cik LIMIT 50
            """, (ticker,))
        else:
            cur.execute("""
                SELECT institution_cik, ticker, shares, value_k, period, filed_date, updated_at
                FROM inst_holdings ORDER BY updated_at DESC LIMIT 50
            """)
        rows = [dict(r) for r in cur.fetchall()]

        cur.close()
        conn.close()
        return jsonify({
            "total_rows":        total,
            "period_distribution": periods,
            "sample_rows":       rows,
            "filter_ticker":     ticker,
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/reset-baseline", methods=["POST"])
def reset_baseline():
    """
    Delete all inst_holdings rows that are NOT from the backfill quarter.
    Pass ?keep_period=Q4+2025 (or whatever the backfill quarter is).
    This cleans up rows incorrectly written by a scan run.
    """
    keep = request.args.get("keep_period", "").strip()
    if not keep:
        return jsonify({"error": "Must supply ?keep_period=Q4+2025"}), 400
    if not db._USE_PG:
        return jsonify({"error": "No DB"}), 500
    try:
        import psycopg2
        conn = db._conn()
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM inst_holdings WHERE period != %s", (keep,))
        to_delete = cur.fetchone()[0]
        cur.execute("DELETE FROM inst_holdings WHERE period != %s", (keep,))
        conn.commit()
        cur.execute("SELECT COUNT(*) FROM inst_holdings")
        remaining = cur.fetchone()[0]
        cur.close()
        conn.close()
        return jsonify({"deleted": to_delete, "remaining": remaining, "kept_period": keep})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/backfill", methods=["POST"])
def trigger_backfill():
    """
    Trigger a 90-day backfill across all universes in background.
    Use this once after deploy to populate the DB.
    """
    t = threading.Thread(target=_run_backfill, daemon=True)
    t.start()
    return jsonify({
        "status":    "started",
        "message":   f"90-day backfill running for all universes: {list(UNIVERSES.keys())}",
        "universes": list(UNIVERSES.keys()),
        "days":      BACKFILL_DAYS,
    })


@app.route("/api/scan-all", methods=["POST"])
def trigger_scan_all():
    """
    Trigger a fresh scan across all universes in background.
    Results are persisted to DB as each universe completes.
    """
    t = threading.Thread(target=_daily_fetch, daemon=True)
    t.start()
    return jsonify({
        "status":    "started",
        "universes": list(UNIVERSES.keys()),
        "message":   f"Scanning {len(UNIVERSES)} universes in background",
    })


@app.route("/api/backfill-prior", methods=["POST"])
def trigger_backfill_prior():
    """
    Seed inst_holdings with the second-most-recent 13F per institution across
    all universes. This establishes the prior-quarter baseline so the next scan
    can derive Initiated / Added / Reduced / Exited signals correctly.

    Uses seed_prior_holdings (unconditional upsert) — always resets the baseline
    regardless of what is currently stored.
    """
    # Collect all unique tickers across every universe
    all_tickers = list({t for tickers in UNIVERSES.values() for t in tickers})

    def _run():
        global _PRIOR_BACKFILL_RUNNING
        _PRIOR_BACKFILL_RUNNING = True
        logger.info("=== Prior-quarter backfill starting (%d unique tickers) ===",
                    len(all_tickers))
        try:
            # Always clear the entire baseline first so we never layer on top
            # of stale data from a previous quarter or a bad scan write.
            db.clear_holdings_baseline()
            logger.info("=== Baseline cleared — seeding prior quarter ===")
            result = backfill_prior_holdings(all_tickers, days=BACKFILL_DAYS)
            logger.info("=== Prior-quarter backfill complete: %s ===", result)
        finally:
            _PRIOR_BACKFILL_RUNNING = False

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return jsonify({
        "status":       "started",
        "message":      "Backfilling prior-quarter holdings for all universes",
        "total_tickers": len(all_tickers),
        "universes":    list(UNIVERSES.keys()),
    })


# ── Full-portfolio 13F store (holdings.py) ───────────────────────────────────
_INGEST_STATE: dict = {"running": False}
_INGEST_LOCK_KEY = 813_013          # Postgres advisory lock id — one ingest across workers


def _run_ingest():
    """Refresh ticker→CUSIP for every universe ticker, then store each tracked manager's
    latest 13F portfolios. Already-stored filings are skipped, so daily runs are cheap."""
    with fmp_meter.job("daily_13f_ingest"):    # FMP calls counted/throttled as a background job (#29)
        res = _run_ingest_inner()
    fmp_meter.log_running_total("after 13F ingest")
    return res          # {"status": "skipped"} when another worker holds the ingest (job_runs, #82)


def _run_ingest_inner():
    st = _INGEST_STATE
    if st.get("running"):
        return {"status": "skipped", "reason": "an ingest is already running in this worker"}
    lock_conn = None
    if holdings._USE_PG:
        import psycopg2
        lock_conn = psycopg2.connect(db.DATABASE_URL)
        cur = lock_conn.cursor()
        cur.execute("SELECT pg_try_advisory_lock(%s)", (_INGEST_LOCK_KEY,))
        if not cur.fetchone()[0]:
            logger.info("13F ingest already running in another worker — skipping")
            lock_conn.close()
            return {"status": "skipped", "reason": "an ingest is already running in another worker"}
    st.clear()
    st.update(running=True, started_at=_now(), managers=[])
    try:
        holdings.init_tables()
        unis = holdings.universe_tickers(UNIVERSES)
        tracked = sorted({t for v in unis.values() for t in v})
        st["tracked_tickers"] = len(tracked)
        st["cusips_fetched"] = holdings.refresh_cusips(tracked)
        try:
            st["splits_checked"] = holdings.refresh_splits(tracked)
        except Exception as e:
            logger.warning("split refresh: %s", e)
        for display_name, cik in scanner.TOP_INSTITUTIONS:
            try:
                r = holdings.ingest_filer(display_name, cik, scanner._sec_get,
                                          scanner._get_info_table_xml, scanner.SUBMISSIONS_BASE)
            except Exception as e:
                logger.exception("ingest %s", display_name)
                r = {"filer": display_name, "error": str(e)}
            st["managers"].append(r)
            scanner._xml_cache.clear()          # big XMLs — don't keep them in memory
        st["finished_at"] = _now()
    except Exception as e:
        logger.exception("13F ingest failed")
        st["error"] = str(e)
    finally:
        st["running"] = False
        if lock_conn is not None:
            lock_conn.close()                   # releases the advisory lock


@app.route("/api/ingest", methods=["POST"])
def ingest_start():
    if _INGEST_STATE.get("running"):
        return jsonify({"status": "already running"})
    threading.Thread(target=job_runs.tracked("daily_13f_ingest_manual", _run_ingest), daemon=True).start()
    return jsonify({"status": "started"})


@app.route("/api/ingest", methods=["GET"])
def ingest_status():
    try:
        store = holdings.store_status()
    except Exception as e:
        store = {"error": str(e)}
    return jsonify({**_INGEST_STATE, "store": store})


@app.route("/api/holdings")
def holdings_api():
    """Latest-quarter 13F holdings of tracked managers for the universe's tickers, each with
    its change vs that manager's prior quarter, portfolio weight and manager tier."""
    universe = request.args.get("universe", "all") or "all"
    try:
        unis = holdings.universe_tickers(UNIVERSES, fetch=not _agent_only())   # the agent key never starts an FMP call
        tickers = set(unis.get(universe, [])) if universe != "all" else {t for v in unis.values() for t in v}
        periods = holdings.available_periods()
        period = request.args.get("period") or holdings.default_period(periods)
        if period == "latest":
            period = None                               # each manager's own latest quarter
        rows = holdings.holdings_view(tickers, period)
        store = holdings.store_status()
    except Exception as e:
        logger.exception("holdings api")
        return jsonify({"status": "error", "error": str(e), "results": [], "count": 0})
    resp = jsonify({"status": "ok" if rows else "no_data", "universe": universe, "count": len(rows),
                    "period": period or "latest", "periods": periods,
                    "results": rows, "scanned_at": store.get("latest_filed"), "store": store})
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/api/holdings/aliases")
def holdings_aliases():
    """Diagnostics for CUSIP changes: ?issuer=EXXON lists every stored CUSIP for that issuer name; without it,
    the CUSIP-link decisions from the last holdings request."""
    iss = (request.args.get("issuer") or "").strip()
    try:
        if iss:
            return jsonify({"issuer": iss, "cusips": holdings.issuer_cusips(iss)})
        return jsonify({"last_decisions": holdings.ALIAS_DEBUG})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


# ── Startup ───────────────────────────────────────────────────────────────────

def _startup():
    # 1. Initialise DB schema
    db.init_db()

    # 2. Load persisted custom universe definitions and merge into UNIVERSES
    custom = db.load_custom_universes()
    for u in custom:
        UNIVERSES[u["key"]] = u["tickers"]
    if custom:
        logger.info("Loaded %d custom universes from DB. Total UNIVERSES: %d", len(custom), len(UNIVERSES))

    # 3. Full-portfolio 13F store: create tables; first run fills it in the background
    try:
        holdings.init_tables()
        if not holdings.store_status().get("filings"):
            logger.info("13F store empty — starting initial ingest")
            threading.Thread(target=job_runs.tracked("daily_13f_ingest_initial", _run_ingest), daemon=True).start()
    except Exception as e:
        logger.warning("13F store init: %s", e)

    # 4. 13F ingest twice a day: 10:00 UTC (5-6am ET, before the Radar pre-market rebuild and the
    #    6:15 ET Morning Brief) and 23:00 UTC (6-7pm ET, so filings made on a deadline day — most
    #    managers file late in the afternoon — are in that evening). Only new filings are downloaded;
    #    an advisory lock stops the second gunicorn worker running it twice.
    scheduler = BackgroundScheduler(timezone="UTC")
    scheduler.add_job(job_runs.tracked("daily_13f_ingest", _run_ingest), "cron", hour="10,23", minute=0,
                      id="daily_13f_ingest", replace_existing=True)
    job_runs.register_schedules(scheduler)      # osprey-markets works out missed runs from these (#82)
    scheduler.start()
    logger.info("Scheduler started — 13F ingest at 10:00 and 23:00 UTC")


# Run startup logic once (gunicorn spawns multiple workers; only master needs this)
# Using a simple flag to avoid double-init in dev mode with reloader
_started = False

@app.before_request
def _lazy_startup():
    global _started
    if not _started:
        _started = True
        _startup()


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    _startup()
    port = int(os.environ.get("PORT", 5002))
    app.run(host="0.0.0.0", port=port)
