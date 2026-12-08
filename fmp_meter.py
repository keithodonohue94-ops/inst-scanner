"""FMP call meter (insider-scanner #29): counts every FMP request by job and endpoint, 429s, and the busiest minute.

Counts live in memory (a few KB): today's counts plus the last 7 days' summaries, reset by a restart. A one-line daily
total is logged when the New York date rolls over. The same file lives in insider-scanner, fund-scanner and inst-scanner;
all three share one FMP key whose limit is 750 calls/minute.

Persistence (#29, Dec 8 2026): after `persist_to(service, connect, pg)` each process upserts its day's totals into
`fmp_daily` (one row per service x New York day x process: summary JSON + calls per minute), every FLUSH_S, when the
day rolls over and at exit, so a weekday's total survives the nightly deploys. A forked child starts counting from
zero (its parent writes its own row), so rows add up. `read_history(days)` sums the rows per service and day and finds
the busiest minute of each service and of all three together. Writes are best effort: a DB problem never affects a call.

Job attribution: `with fmp_meter.job("eod"):` labels calls made in that context (a ContextVar, so it also reaches
Starlette's threadpool for sync routes). Plain threads and thread pools don't inherit it (wrap them with `bound()`), so a call from an unlabelled thread is attributed to the single running job, "overlap:a+b" when
several run at once, or "request" (a live tab / manual route) when none is running.

`get(url, params, ...)` is the metered GET: on HTTP 429 a background job waits (max of Retry-After and 5/15/30 s, with
jitter, at most 50 s in all) and retries up to 3 times instead of dropping the data; a live request retries once after
~2 s so it never stalls a worker.

Throttle: every request first takes a token from a per-process bucket (FMP_RATE_PER_MIN, default 300/min, burst 10),
so the two apps together stay near 600/min, under the key's shared 750/min. A background job waits for its slot.
Live work (a request, or a tab's `live_scan`) is unthrottled while no background job runs; while one runs, a live_scan
queues for slots and a single request waits at most ~2 s and then goes anyway (`throttle_skipped`). Waits are summed
per day.
"""
import atexit
import contextvars
import logging
import os
import random
import threading
import time
from collections import Counter
from contextlib import contextmanager
from datetime import datetime
from zoneinfo import ZoneInfo

log = logging.getLogger(__name__)
_NY = ZoneInfo("America/New_York")
RETRY_WAITS = (5, 15, 30)            # background jobs: back-off before retries 1..3
ROUTE_RETRY_WAITS = (2,)             # live requests (label "route:..." / "request"): one short retry, never a long stall
MAX_TOTAL_WAIT_S = 50                # cap on all back-off for one call, Retry-After included


def _env_rate() -> float:
    try:
        return max(0.0, float(os.environ.get("FMP_RATE_PER_MIN", "300") or 300))
    except ValueError:
        return 300.0


RATE_PER_MIN = _env_rate()           # per process; 0 disables the throttle
BURST = 10                           # tokens that can be spent at once after an idle spell
ROUTE_MAX_THROTTLE_S = 2.0           # a live request never waits longer than this for a slot
_mono = time.monotonic               # bound at import so tests can stub time.sleep without touching the throttle
_tsleep = time.sleep
_flush_sleep = time.sleep            # the flush thread's own reference: tests that stub sleeps can't make it spin
_bucket_lock = threading.Lock()
_bucket = {"tokens": float(BURST), "t": None}

_lock = threading.Lock()
_label: contextvars.ContextVar = contextvars.ContextVar("fmp_job", default=None)   # propagates into FastAPI/Starlette threadpool calls
_active: Counter = Counter()          # running job labels (count, so nested/duplicate labels are safe)
_state = {"day": None, "calls": Counter(), "r429": Counter(), "minutes": Counter(), "peak_min": 0, "peak_at": None,
          "retried_ok": 0, "gave_up": 0,
          "throttled": 0, "throttle_wait_s": 0.0, "throttle_skipped": 0}
_history: list = []                   # last 7 day summaries
FLUSH_S = 600                         # persisted every 10 min (and at day roll-over / exit) once persist_to() is set
_persist = {"service": None, "connect": None, "pg": False, "ready": False, "flusher_pid": None, "last_try": 0.0}
_pending: list = []                   # (summary, minutes) of days closed since the last flush
_flush_lock = threading.Lock()


def _today() -> str:
    return datetime.now(_NY).date().isoformat()


def _summary(st: dict) -> dict:
    by_job: Counter = Counter()
    by_ep: Counter = Counter()
    for (j, ep), n in st["calls"].items():
        by_job[j] += n
        by_ep[ep] += n
    r429_job: Counter = Counter()
    for (j, _ep), n in st["r429"].items():
        r429_job[j] += n
    return {"day": st["day"], "total": sum(st["calls"].values()), "http_429": sum(st["r429"].values()),
            "retried_ok": st["retried_ok"], "gave_up_after_429": st["gave_up"],
            "peak_per_minute": st["peak_min"], "peak_minute": st["peak_at"],
            "throttle": {"rate_per_min": RATE_PER_MIN, "waited_calls": st.get("throttled", 0),
                         "wait_s": round(st.get("throttle_wait_s", 0.0), 1), "skipped": st.get("throttle_skipped", 0)},
            "by_job": dict(by_job.most_common()), "by_endpoint": dict(by_ep.most_common(25)),
            "http_429_by_job": dict(r429_job.most_common())}


def _roll(day: str):
    """Caller holds _lock."""
    if _state["day"] == day:
        return
    if _state["day"] is not None:
        s = _summary(_state)
        if _persist["service"] and s["total"]:
            _pending.append((s, dict(_state["minutes"])))     # written at the next flush
            del _pending[:-7]
        _history.append(s)
        del _history[:-7]
        log.info("FMP calls %s: total %d, 429 %d (retried ok %d, gave up %d), peak %d/min at %s, by job %s",
                 s["day"], s["total"], s["http_429"], s["retried_ok"], s["gave_up_after_429"],
                 s["peak_per_minute"], s["peak_minute"], s["by_job"])
    _state.update(day=day, calls=Counter(), r429=Counter(), minutes=Counter(), peak_min=0, peak_at=None,
                  retried_ok=0, gave_up=0, throttled=0, throttle_wait_s=0.0, throttle_skipped=0)


def current_job() -> str:
    j = _label.get()
    if j:
        return j
    with _lock:
        running = sorted(k for k, v in _active.items() if v > 0)
    if not running:
        return "request"
    return running[0] if len(running) == 1 else "overlap:" + "+".join(running)


def set_thread_label(label: str | None):
    """Label the current context without a with-block (Flask request hooks, Starlette middleware)."""
    _label.set(label)


@contextmanager
def job(label: str, register: bool = True):
    """Label FMP calls in this context. register=False labels without counting as a running job (fallback)."""
    tok = _label.set(label)
    if register:
        with _lock:
            _active[label] += 1
    try:
        yield
    finally:
        _label.reset(tok)
        if register:
            with _lock:
                _active[label] -= 1
                if _active[label] <= 0:
                    del _active[label]


def bound(fn, label: str | None = None):
    """Wrap fn for a worker thread so its calls carry the submitting thread's job label."""
    lab = label or current_job()

    reg = not (lab == "request" or lab.startswith(("overlap:", "route:")))   # only real jobs count as running

    def run(*a, **k):
        with job(lab, register=reg):
            return fn(*a, **k)
    return run


def _endpoint(url: str) -> str:
    tail = url.split("/stable/", 1)[-1] if "/stable/" in url else url.rsplit("/", 1)[-1]
    return tail.split("?", 1)[0][:60]


def record(url: str, status: int | None):
    """Count one request (status None = network error before a response)."""
    j, ep = current_job(), _endpoint(url)
    _ensure_flusher()
    now = datetime.now(_NY)
    minute = now.strftime("%H:%M")
    with _lock:
        _roll(now.date().isoformat())
        _state["calls"][(j, ep)] += 1
        if status == 429:
            _state["r429"][(j, ep)] += 1
        m = _state["minutes"]
        m[minute] += 1
        if m[minute] > _state["peak_min"]:
            _state["peak_min"], _state["peak_at"] = m[minute], minute
        if len(m) > 180:                       # keep only recent minutes (peak is already recorded)
            for k in sorted(m)[:-120]:
                del m[k]


def _is_live(label: str) -> bool:
    return label == "request" or label.startswith("route:")


def throttle():
    """Take one slot from the token bucket, sleeping until it is ours. Slots are reserved under the lock (the bucket
    may go negative), so concurrent threads queue in order instead of waking together. Returns seconds waited."""
    rate = RATE_PER_MIN / 60.0
    if rate <= 0:
        return 0.0
    label = current_job()
    live = _is_live(label) or label == "live_scan"
    if live:
        with _lock:
            bg = [k for k, v in _active.items() if v > 0 and k != "live_scan"]
        if not bg:
            return 0.0                         # a live tab with no background job running: unthrottled, as before
        live = label != "live_scan"            # live_scan threads queue behind the job; a single request only waits ≤2 s
    with _bucket_lock:
        now = _mono()
        b = _bucket
        if b["t"] is not None:
            b["tokens"] = min(float(BURST), b["tokens"] + (now - b["t"]) * rate)
        b["t"] = now
        b["tokens"] -= 1.0
        wait = -b["tokens"] / rate if b["tokens"] < 0 else 0.0
        if live and wait > ROUTE_MAX_THROTTLE_S:
            b["tokens"] += 1.0                 # give the slot back: a live request goes now rather than stall a worker
            skipped, wait = True, 0.0
        else:
            skipped = False
    with _lock:
        _roll(_today())
        if skipped:
            _state["throttle_skipped"] += 1
        elif wait > 0:
            _state["throttled"] += 1
            _state["throttle_wait_s"] += wait
    if wait > 0:
        _tsleep(wait)
    return wait


def get(session_get, url: str, params: dict, **kw):
    """Metered GET with 429 back-off. `session_get` is requests.get (or a session's .get). Returns the last response;
    network errors propagate after being counted."""
    attempt, waited = 0, 0.0
    while True:
        throttle()
        try:
            r = session_get(url, params=params, **kw)
        except Exception:
            record(url, None)
            raise
        record(url, r.status_code)
        if r.status_code != 429:
            if attempt:
                with _lock:
                    _state["retried_ok"] += 1
            return r
        label = current_job()
        waits = ROUTE_RETRY_WAITS if label.startswith("route:") or label == "request" else RETRY_WAITS
        if attempt >= len(waits) or waited >= MAX_TOTAL_WAIT_S:
            with _lock:
                _state["gave_up"] += 1
            log.warning("FMP 429 on %s (job %s): gave up after %d retries", _endpoint(url), label, attempt)
            return r
        wait = waits[attempt]
        try:
            wait = max(wait, int(r.headers.get("Retry-After", 0)))
        except (TypeError, ValueError):
            pass
        wait = min(wait * random.uniform(1.0, 1.25), MAX_TOTAL_WAIT_S - waited)   # jitter: threads don't retry in step
        log.warning("FMP 429 on %s (job %s): waiting %.0fs, retry %d/%d", _endpoint(url), label, wait,
                    attempt + 1, len(waits))
        time.sleep(wait)
        waited += wait
        attempt += 1


_PROC = {"pid": os.getpid(), "forked_at": None, "proc": f"{os.getpid()}-{int(time.time())}"}


def _after_fork_in_child():
    """A forked child (e.g. a gunicorn worker forked from a preloaded master) inherits a copy of this module but none
    of the parent's threads: jobs registered in `_active` are not running here, and a lock held by a parent thread at
    fork time would stay locked forever. Clear the running jobs (else the throttle treats a ghost job as running and
    slows live scans) and recreate the locks. The child counts from zero: calls before the fork are the parent's, which
    persists them in its own fmp_daily row (#29), so the rows add up without double counting."""
    global _lock, _bucket_lock, _flush_lock
    _lock = threading.Lock()
    _bucket_lock = threading.Lock()
    _flush_lock = threading.Lock()
    _active.clear()
    day = _state["day"]
    _state.update(day=None, calls=Counter(), r429=Counter(), minutes=Counter(), peak_min=0, peak_at=None,
                  retried_ok=0, gave_up=0, throttled=0, throttle_wait_s=0.0, throttle_skipped=0)
    _state["day"] = day
    _pending.clear()
    _label.set(None)
    _PROC.update(pid=os.getpid(), forked_at=datetime.now(_NY).isoformat(timespec="seconds"),
                 proc=f"{os.getpid()}-{int(time.time())}")


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


def snapshot() -> dict:
    with _lock:
        _roll(_today())
        today = _summary(_state)
        running = sorted(_active)
        minutes = dict(sorted(_state["minutes"].items())[-120:])
    out = {"today": today, "previous_days": list(reversed(_history)), "running_jobs": running,
           "recent_minutes": minutes,      # HH:MM (New York) -> calls: sum both apps per minute vs the shared 750/min
           "note": "in memory since the last restart (daily totals are also persisted: fmp_daily); New York dates",
           "pid": _PROC["pid"]}
    if _PROC["forked_at"]:
        out["forked_at"] = _PROC["forked_at"]
        out["note"] += ("; this process was forked at forked_at: calls before then are the parent's, and jobs running "
                        "in the parent (e.g. the scheduler's) are not counted here after it; counts here start at the fork")
    return out


def roll():
    """Close the day if the date has changed (logs yesterday's total). Cheap; call from an hourly job."""
    with _lock:
        _roll(_today())


def log_running_total(reason: str):
    """Log today's running total (end of a big job, process exit) so a restart doesn't lose the measurement."""
    with _lock:
        s = _summary(_state)
    if s["total"]:
        log.info("FMP calls %s so far (%s): total %d, 429 %d (retried ok %d, gave up %d), peak %d/min at %s, by job %s",
                 s["day"], reason, s["total"], s["http_429"], s["retried_ok"], s["gave_up_after_429"],
                 s["peak_per_minute"], s["peak_minute"], s["by_job"])


atexit.register(log_running_total, "process exit")


# ── persistence (#29) ────────────────────────────────────────────────────────────────────────────────────────────────
RETRY_S = 300                         # a failed table setup is retried at most this often


def persist_to(service: str, connect, pg: bool):
    """Persist this process's daily totals to `fmp_daily` (connect() -> a DB-API connection, psycopg2 or sqlite3)."""
    _persist.update(service=service, connect=connect, pg=bool(pg), ready=False, last_try=0.0)
    _ensure_flusher()


def _ensure_flusher():
    """One daemon flush thread per process (a forked child has none of its parent's threads, so it starts its own)."""
    if not _persist["service"] or _persist["flusher_pid"] == os.getpid():
        return
    with _lock:
        if _persist["flusher_pid"] == os.getpid():
            return
        _persist["flusher_pid"] = os.getpid()

    def loop():
        while True:
            _flush_sleep(FLUSH_S)
            try:
                flush()
            except Exception:                  # never let the thread die
                log.warning("fmp_daily flush failed", exc_info=True)

    threading.Thread(target=loop, name="fmp-meter-flush", daemon=True).start()


def _q(sql: str) -> str:
    return sql.replace("?", "%s") if _persist["pg"] else sql


def _setup(conn, final: bool = False) -> bool:
    """Create the table once. Two processes creating it at the same moment can collide on Postgres (UniqueViolation
    on pg_type): then the table exists anyway, which a plain SELECT confirms."""
    if _persist["ready"]:
        return True
    if not final and _persist["last_try"] and time.monotonic() - _persist["last_try"] < RETRY_S:
        return False
    _persist["last_try"] = time.monotonic()
    cur = conn.cursor()
    try:
        cur.execute("""CREATE TABLE IF NOT EXISTS fmp_daily (
            service TEXT NOT NULL, day TEXT NOT NULL, proc TEXT NOT NULL, pid INTEGER, updated_at TEXT,
            total INTEGER, http_429 INTEGER, summary TEXT, minutes TEXT, PRIMARY KEY (service, day, proc))""")
        conn.commit()
    except Exception:
        conn.rollback()
        cur = conn.cursor()
        cur.execute("SELECT 1 FROM fmp_daily WHERE 1 = 0")      # raises if the table really isn't there
        cur.fetchall()
    _persist["ready"] = True
    return True


def flush(final: bool = False) -> bool:
    """Upsert today's running totals (and any day closed since the last flush) for this process. Best effort.
    final=True (at exit): ignores the setup back-off and waits at most 15 s for a flush already under way."""
    if not _persist["service"] or not _persist["connect"]:
        return False
    import json
    if not _flush_lock.acquire(timeout=15 if final else 60):      # never hang job_check on a stuck flush
        return False
    try:       # snapshot inside _flush_lock, so an older snapshot can never be written after a newer one
        with _lock:
            _roll(_today())
            items = list(_pending)
            _pending.clear()
            cur = _summary(_state)
            if cur["total"]:
                items.append((cur, dict(_state["minutes"])))
        if not items:
            return True
        ok = False
        conn = None
        try:
            conn = _persist["connect"]()
            if _setup(conn, final):
                c = conn.cursor()
                now = datetime.now(_NY).isoformat(timespec="seconds")
                svc, proc = _persist["service"], _PROC["proc"]
                for s, minutes in items:
                    c.execute(_q("SELECT minutes FROM fmp_daily WHERE service = ? AND day = ? AND proc = ?"),
                              (svc, s["day"], proc))
                    row = c.fetchone()
                    merged = {}
                    if row and row[0]:
                        try:
                            merged = json.loads(row[0])
                        except ValueError:
                            merged = {}
                    for k, v in minutes.items():          # counts are cumulative: the larger reading wins
                        merged[k] = max(int(merged.get(k, 0)), int(v))
                    c.execute(_q("""INSERT INTO fmp_daily (service, day, proc, pid, updated_at, total, http_429, summary, minutes)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (service, day, proc) DO UPDATE SET pid = excluded.pid, updated_at = excluded.updated_at,
                          total = excluded.total, http_429 = excluded.http_429, summary = excluded.summary,
                          minutes = excluded.minutes"""),
                              (svc, s["day"], proc, _PROC["pid"], now, s["total"], s["http_429"],
                               json.dumps(s, sort_keys=True), json.dumps(dict(sorted(merged.items())))))
                conn.commit()
                ok = True
        except Exception as e:
            log.warning("fmp_daily: write failed (%s); retried at the next flush", type(e).__name__)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
        if not ok:
            closed = [it for it in items if it[0]["day"] != cur["day"]]
            with _lock:
                _pending[:0] = closed              # closed days are kept for the next try (today is rebuilt anyway)
                del _pending[:-7]
        return ok
    finally:
        _flush_lock.release()


def read_history(connect, pg: bool, days: int = 14, today: str | None = None) -> list:
    """Per New York day (newest first): each service's summed totals across its processes, its busiest minute, and the
    busiest minute of all services together (the shared 750/min key). Reads only the last `days` days."""
    import json
    from datetime import date, timedelta
    end = date.fromisoformat(today or _today())
    since = (end - timedelta(days=days - 1)).isoformat()
    conn = connect()
    try:
        c = conn.cursor()
        c.execute("SELECT service, day, proc, total, http_429, summary, minutes FROM fmp_daily WHERE day >= "
                  + ("%s" if pg else "?") + " ORDER BY day DESC, service", (since,))
        rows = c.fetchall()
    finally:
        conn.close()
    by_day: dict = {}
    for svc, day, _proc, total, r429, summ, mins in rows:
        d = by_day.setdefault(day, {"day": day, "services": {}, "_all": Counter()})
        sv = d["services"].setdefault(svc, {"total": 0, "http_429": 0, "gave_up_after_429": 0, "processes": 0,
                                            "throttle_wait_s": 0.0, "by_job": Counter(), "by_endpoint": Counter(),
                                            "_min": Counter()})
        try:
            s = json.loads(summ or "{}")
        except ValueError:
            s = {}
        try:
            m = json.loads(mins or "{}")
        except ValueError:
            m = {}
        sv["total"] += int(total or 0)
        sv["http_429"] += int(r429 or 0)
        sv["gave_up_after_429"] += int(s.get("gave_up_after_429") or 0)
        sv["throttle_wait_s"] += float((s.get("throttle") or {}).get("wait_s") or 0)
        sv["processes"] += 1
        sv["by_job"].update({k: int(v) for k, v in (s.get("by_job") or {}).items()})
        sv["by_endpoint"].update({k: int(v) for k, v in (s.get("by_endpoint") or {}).items()})   # each row: its top 25
        for k, v in m.items():
            sv["_min"][k] += int(v)
            d["_all"][k] += int(v)
    out = []
    for day in sorted(by_day, reverse=True):
        d = by_day[day]
        for sv in d["services"].values():
            mm = sv.pop("_min")
            pk = max(mm.items(), key=lambda kv: (kv[1], kv[0])) if mm else (None, 0)
            sv["peak_per_minute"], sv["peak_minute"] = pk[1], pk[0]
            sv["throttle_wait_s"] = round(sv["throttle_wait_s"], 1)
            sv["by_job"] = dict(sv["by_job"].most_common())
            sv["by_endpoint"] = dict(sv["by_endpoint"].most_common(25))
        allm = d.pop("_all")
        pk = max(allm.items(), key=lambda kv: (kv[1], kv[0])) if allm else (None, 0)
        d["total"] = sum(sv["total"] for sv in d["services"].values())
        d["http_429"] = sum(sv["http_429"] for sv in d["services"].values())
        d["combined_peak_per_minute"], d["combined_peak_minute"] = pk[1], pk[0]
        out.append(d)
    return out


atexit.register(lambda: _persist["service"] and flush(final=True))
