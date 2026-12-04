"""FMP call meter (insider-scanner #29): counts every FMP request by job and endpoint, 429s, and the busiest minute.

In memory only (no DB table, a few KB): today's counts plus the last 7 days' summaries, reset by a restart.
A one-line daily total is logged when the New York date rolls over. The same file lives in insider-scanner and
fund-scanner; both apps share one FMP key whose limit is 750 calls/minute.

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
_bucket_lock = threading.Lock()
_bucket = {"tokens": float(BURST), "t": None}

_lock = threading.Lock()
_label: contextvars.ContextVar = contextvars.ContextVar("fmp_job", default=None)   # propagates into FastAPI/Starlette threadpool calls
_active: Counter = Counter()          # running job labels (count, so nested/duplicate labels are safe)
_state = {"day": None, "calls": Counter(), "r429": Counter(), "minutes": Counter(), "peak_min": 0, "peak_at": None,
          "retried_ok": 0, "gave_up": 0,
          "throttled": 0, "throttle_wait_s": 0.0, "throttle_skipped": 0}
_history: list = []                   # last 7 day summaries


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


_PROC = {"pid": os.getpid(), "forked_at": None}


def _after_fork_in_child():
    """A forked child (e.g. a gunicorn worker forked from a preloaded master) inherits a copy of this module but none
    of the parent's threads: jobs registered in `_active` are not running here, and a lock held by a parent thread at
    fork time would stay locked forever. Clear the running jobs (else the throttle treats a ghost job as running and
    slows live scans) and recreate the locks. Counts made before the fork stay (they are the parent's, up to the fork)."""
    global _lock, _bucket_lock
    _lock = threading.Lock()
    _bucket_lock = threading.Lock()
    _active.clear()
    _label.set(None)
    _PROC.update(pid=os.getpid(), forked_at=datetime.now(_NY).isoformat(timespec="seconds"))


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
           "note": "in memory since the last restart; New York dates", "pid": _PROC["pid"]}
    if _PROC["forked_at"]:
        out["forked_at"] = _PROC["forked_at"]
        out["note"] += ("; this process was forked at forked_at: calls before then are the parent's, and jobs running "
                        "in the parent (e.g. the scheduler's) are not counted here after it")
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
