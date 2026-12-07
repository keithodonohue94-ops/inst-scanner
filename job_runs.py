"""Job run rows for the Osprey services other than osprey-markets (insider-scanner #82).

The SAME FILE lives in fund-scanner and inst-scanner (change both). osprey-markets has its own jobs.py, which owns the
rules: its hourly job_check reads these rows from the shared osprey-db and marks killed runs (still 'running' with a
heartbeat older than 30 min: the process died) and missed fire times (from `job_schedules`; a run of `<id>_manual`,
`<id>_catchup`… counts for `<id>`), and emails failures via Resend (one per job per day).
This module only writes:
  * `job_runs`: one row per run (service, job_id, started/finished, ok / error / skipped, n_rows, RSS start/end/peak);
    error = the job raised, returned {"status": "error"}, or logged at ERROR from its own thread (same rule as
    osprey-markets). Returning {"status": "skipped"} records "skipped" (e.g. another process holds the job's lock).
  * `_startup` rows: one per process start that runs a scheduler.
  * `job_schedules`: each scheduled job's cron fields, time zone and misfire grace, so osprey-markets can work out
    the fire times without this service's scheduler. Jobs no longer scheduled are marked active = 0.
Rows come from the DB, so a forked worker (fund-scanner under gunicorn --preload) reads the truth, not a copy.
Every write is best effort: a DB problem never stops or fails the job itself.
"""
from __future__ import annotations

import json
import logging
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone

log = logging.getLogger(__name__)

SERVICE: str | None = None
_connect = None          # () -> DB-API connection (psycopg2 or sqlite3)
_pg = False
_ready = False
_running: dict = {}
_lock = threading.Lock()
_last_try = 0.0
RETRY_S = 300            # a failed setup (DB down at boot) is retried this often, lazily, instead of never
HEARTBEAT_S = 300        # a running job stamps heartbeat_at this often; osprey-markets calls a run whose heartbeat is
                         # older than 30 min killed (works across gunicorn workers and forks, unlike process starts)


def _after_fork():
    """A forked child (gunicorn worker under --preload) has none of the parent's job threads."""
    global _lock
    _lock = threading.Lock()
    _running.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)

_SECRET_RE = re.compile(r"((?:api_?key|apikey|token|access_token|key|password)=)[^&\s'\"]+|(Bearer\s+)[A-Za-z0-9._~+/=-]+",
                        re.IGNORECASE)


def scrub(text: str | None) -> str | None:
    """Remove API keys / tokens from error text before it is stored (URLs in exceptions carry them)."""
    return _SECRET_RE.sub(lambda m: (m.group(1) or m.group(2)) + "***", text) if text else text


def _iso(d: datetime | None = None) -> str:
    d = d or datetime.now(timezone.utc)
    return d.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _q(sql: str) -> str:
    return sql.replace("?", "%s") if _pg else sql


def _exec(sql: str, params=(), fetch: bool = False):
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(_q(sql), params)
        out = cur.fetchall() if fetch else (cur.fetchone()[0] if "RETURNING" in sql else getattr(cur, "lastrowid", None))
        conn.commit()
        return out
    finally:
        conn.close()


def configure(service: str, connect, pg: bool) -> bool:
    """Create the tables/columns (idempotent; osprey-markets' jobs.py creates the same job_runs table). Returns
    whether tracking is on (False with no database: runs are then simply not recorded)."""
    global SERVICE, _connect, _pg, _ready, _last_try
    SERVICE, _connect, _pg = service, connect, pg
    _last_try = time.monotonic()
    if connect is None:
        return False
    pk = "SERIAL PRIMARY KEY" if pg else "INTEGER PRIMARY KEY AUTOINCREMENT"
    real = "DOUBLE PRECISION" if pg else "REAL"
    try:
        _exec(f"""CREATE TABLE IF NOT EXISTS job_runs (
            id {pk}, job_id TEXT NOT NULL, started_at TEXT NOT NULL, finished_at TEXT,
            status TEXT NOT NULL, error TEXT, n_rows INTEGER, fire_time TEXT, alerted_at TEXT)""")
        _exec(f"""CREATE TABLE IF NOT EXISTS job_schedules (
            service TEXT NOT NULL, job_id TEXT NOT NULL, trigger TEXT NOT NULL, misfire_grace INTEGER,
            active INTEGER NOT NULL DEFAULT 1, created_at TEXT, updated_at TEXT, PRIMARY KEY (service, job_id))""")
    except Exception:
        log.warning("job_runs: table setup failed; runs won't be recorded", exc_info=True)
        return False
    for col in (f"rss_start_mb {real}", f"rss_end_mb {real}", f"rss_peak_mb {real}", "peak_shared INTEGER",
                "mem_detail TEXT", "service TEXT", "heartbeat_at TEXT"):
        try:
            _exec(f"ALTER TABLE job_runs ADD COLUMN {'IF NOT EXISTS ' if pg else ''}{col}")
        except Exception:
            pass          # sqlite: the column already exists
    _ready = True
    return True


def _ensure() -> bool:
    """Tracking on? If setup failed (e.g. the DB was unreachable at boot), retry it at most every RETRY_S."""
    if _ready:
        return True
    if _connect is None or SERVICE is None or time.monotonic() - _last_try < RETRY_S:
        return False
    return configure(SERVICE, _connect, _pg)


def record_startup():
    """One row per start of a process that runs the scheduler: osprey-markets marks a run still 'running' from before
    it as killed."""
    if not _ensure():
        return
    try:
        t = _iso()
        _exec("INSERT INTO job_runs (job_id, started_at, finished_at, status, service) VALUES (?, ?, ?, ?, ?)",
              ("_startup", t, t, "ok", SERVICE))
    except Exception:
        log.warning("job_runs: startup row failed", exc_info=True)


def trigger_spec(trigger) -> dict | None:
    """A CronTrigger as {"type": "cron", "fields": {...non-default fields...}, "tz": "..."}; None for other triggers."""
    fields = getattr(trigger, "fields", None)
    if fields is None or not hasattr(trigger, "timezone"):
        return None
    return {"type": "cron", "fields": {f.name: str(f) for f in fields if not f.is_default}, "tz": str(trigger.timezone)}


def _grace(job) -> int | None:
    """misfire_grace_time in seconds (None = APScheduler's default); an unstarted scheduler's jobs may hold a
    placeholder object instead of a number."""
    g = getattr(job, "misfire_grace_time", None)
    return int(g) if isinstance(g, (int, float)) and not isinstance(g, bool) else None


def register_schedules(scheduler):
    """Store every cron job's schedule (upsert); jobs no longer scheduled here are marked active = 0."""
    if not _ensure():
        return
    try:
        now = _iso()
        ids = []
        for job in scheduler.get_jobs():
            spec = trigger_spec(job.trigger)
            if spec is None:
                continue
            ids.append(job.id)
            _exec("""INSERT INTO job_schedules (service, job_id, trigger, misfire_grace, active, created_at, updated_at)
                     VALUES (?, ?, ?, ?, 1, ?, ?) ON CONFLICT (service, job_id) DO UPDATE SET trigger = EXCLUDED.trigger,
                     misfire_grace = EXCLUDED.misfire_grace, active = 1, updated_at = EXCLUDED.updated_at""",
                  (SERVICE, job.id, json.dumps(spec), _grace(job), now, now))
        for (jid,) in _exec("SELECT job_id FROM job_schedules WHERE service = ? AND active = 1", (SERVICE,), fetch=True):
            if jid not in ids:
                _exec("UPDATE job_schedules SET active = 0, updated_at = ? WHERE service = ? AND job_id = ?", (now, SERVICE, jid))
    except Exception:
        log.warning("job_runs: schedule registration failed", exc_info=True)


# ── memory (same readings as osprey-markets' jobs.py) ─────────────────────────
def _proc_mb(field: str) -> float | None:
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith(field + ":"):
                    return round(int(line.split()[1]) / 1024, 1)
    except Exception:
        return None
    return None


def _reset_peak() -> bool:
    try:
        with open("/proc/self/clear_refs", "w") as f:
            f.write("5")
        return True
    except Exception:
        return False


class _ThreadErrors(logging.Handler):
    """Collects ERROR+ records emitted from one thread (the job's)."""

    def __init__(self, thread_id: int):
        super().__init__(level=logging.ERROR)
        self.thread_id, self.msgs = thread_id, []

    def emit(self, record):
        if record.thread == self.thread_id and len(self.msgs) < 5:
            try:
                msg = record.getMessage()
            except Exception:
                msg = str(record.msg)
            if record.exc_info and record.exc_info[1] is not None:
                msg += f": {type(record.exc_info[1]).__name__}: {record.exc_info[1]}"
            self.msgs.append(f"{record.name}: {msg}"[:500])


def _rows_from(result) -> int | None:
    if isinstance(result, bool):
        return None
    if isinstance(result, int):
        return result
    if isinstance(result, dict):
        for k in ("rows", "n_rows", "saved", "rows_written"):
            v = result.get(k)
            if isinstance(v, int) and not isinstance(v, bool):
                return v
    return None


def tracked(job_id: str, fn):
    def run(*a, **kw):
        return run_tracked(job_id, fn, *a, **kw)
    run.__name__ = run.__qualname__ = f"tracked_{job_id}"
    return run


def run_tracked(job_id: str, fn, *args, **kwargs):
    """Run fn, recording one job_runs row. Never raises (like APScheduler, which would only log it)."""
    run_id = None
    if _ensure():
        try:
            t = _iso()
            run_id = _exec("INSERT INTO job_runs (job_id, started_at, status, service, heartbeat_at) VALUES (?, ?, ?, ?, ?)"
                           + (" RETURNING id" if _pg else ""), (job_id, t, "running", SERVICE, t))
        except Exception:
            log.warning("job_runs insert failed for %s", job_id, exc_info=True)
    stop = threading.Event()
    if run_id is not None:
        def beat():
            while not stop.wait(HEARTBEAT_S):
                try:
                    _exec("UPDATE job_runs SET heartbeat_at = ? WHERE id = ? AND status = 'running'", (_iso(), run_id))
                except Exception:
                    log.debug("job_runs heartbeat failed", exc_info=True)
        threading.Thread(target=beat, name=f"job-heartbeat-{job_id}", daemon=True).start()
    key = f"{job_id}#{run_id}#{threading.get_ident()}"
    with _lock:
        alone = not _running
        for v in _running.values():
            v["exclusive"] = False
        _running[key] = {"exclusive": alone and _reset_peak()}
    rss0 = _proc_mb("VmRSS")
    h = _ThreadErrors(threading.get_ident())
    root = logging.getLogger()
    root.addHandler(h)
    result, err, exc_info = None, None, None
    try:
        result = fn(*args, **kwargs)
    except Exception as e:
        err, exc_info = f"{type(e).__name__}: {e}", sys.exc_info()
    finally:
        root.removeHandler(h)
        stop.set()
    if exc_info:
        log.error("job %s raised", job_id, exc_info=exc_info)
    status = "ok"
    if err is None and isinstance(result, dict) and result.get("status") == "error":
        err = str(result.get("error") or "returned status=error")
    if err is None and h.msgs:
        err = "; ".join(h.msgs)
    if err:
        status = "error"
    elif isinstance(result, dict) and result.get("status") == "skipped":
        status = "skipped"
        err = str(result.get("reason") or result.get("why") or "") or None
    err = scrub(err)
    with _lock:
        me = _running.pop(key, {})
    rss1, peak = _proc_mb("VmRSS"), _proc_mb("VmHWM")
    if run_id is not None:
        try:
            _exec("UPDATE job_runs SET finished_at = ?, status = ?, error = ?, n_rows = ?, rss_start_mb = ?, rss_end_mb = ?, "
                  "rss_peak_mb = ?, peak_shared = ?, mem_detail = ? WHERE id = ?",   # also over a premature 'killed'

                  (_iso(), status, (err or None) and err[:2000], _rows_from(result), rss0, rss1, peak,
                   0 if me.get("exclusive") else 1, json.dumps({"pid": os.getpid()}), run_id))
        except Exception:
            log.warning("job_runs update failed for %s", job_id, exc_info=True)
    return result


def last_runs(job_ids) -> dict:
    """{job_id: {"last": row, "last_ok": finished_at}} for this service, from the DB (not process state)."""
    out = {j: {"last": None, "last_ok": None} for j in job_ids}
    if not _ready or not job_ids:
        return out
    try:
        ph = ",".join("?" * len(job_ids))
        rows = _exec(f"""SELECT job_id, started_at, finished_at, status, error, n_rows, rss_start_mb, rss_end_mb, rss_peak_mb
                         FROM job_runs WHERE service = ? AND job_id IN ({ph}) ORDER BY started_at DESC, id DESC LIMIT 200""",
                     (SERVICE, *job_ids), fetch=True)
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"}
    cols = ("job_id", "started_at", "finished_at", "status", "error", "n_rows", "rss_start_mb", "rss_end_mb", "rss_peak_mb")
    for r in rows:
        d = dict(zip(cols, r))
        o = out[d["job_id"]]
        if o["last"] is None:
            o["last"] = d
        if o["last_ok"] is None and d["status"] == "ok":
            o["last_ok"] = d["finished_at"]
    return out
