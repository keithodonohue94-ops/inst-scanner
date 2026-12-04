"""inst-scanner FMP calls go through fmp_meter (insider-scanner #29): counted by job/route, 429 retried, the app's
own 120/min throttle, a failed profile never stores an empty CUSIP, /api/stats shows totals only.
    python tests/fmp_meter_test.py   (offline: fake requests.get, temp SQLite)"""
import os
import sys
import tempfile

os.environ.pop("DATABASE_URL", None)
os.environ.pop("INST_FMP_RATE_PER_MIN", None)
os.environ["INST_SQLITE_PATH"] = os.path.join(tempfile.mkdtemp(), "t.db")
os.environ["FMP_API_KEY"] = "testkey-not-real"
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import fmp_meter  # noqa: E402
import holdings as H  # noqa: E402
import app as A  # noqa: E402

assert fmp_meter.RATE_PER_MIN == 120.0, fmp_meter.RATE_PER_MIN       # inst-scanner's share of the 750/min key
fmp_meter.RATE_PER_MIN = 0                                           # no real waiting in the test
fmp_meter.RETRY_WAITS = (0, 0, 0)
fmp_meter.ROUTE_RETRY_WAITS = (0,)
H.time.sleep = lambda s: None
fmp_meter.time.sleep = lambda s: None


class R:
    def __init__(self, code, data=None):
        self.status_code, self._d, self.headers = code, data, {}

    def json(self):
        return self._d


script = {}      # symbol -> list of responses, popped in order
calls = []


def fake_get(url, params=None, **kw):
    calls.append((url, dict(params or {})))
    q = script[params.get("symbol")]
    return q.pop(0) if len(q) > 1 else q[0]


H.requests.get = fake_get
H.init_tables()

# AAA: one 429, then a profile -> retried and stored.  BBB: 429 on every try -> skipped (no row).  CCC: no profile
# ([] = FMP answered, nothing known) -> row with empty CUSIP, as before.  DDD: network error -> skipped.
script.update({"AAA": [R(429), R(200, [{"cusip": "123456789", "companyName": "Aaa Inc"}])],
               "BBB": [R(429)], "CCC": [R(200, [])], "DDD": [None]})


def fake_get2(url, params=None, **kw):
    r = fake_get(url, params, **kw)
    if r is None:
        raise ConnectionError("boom")
    return r


H.requests.get = fake_get2
with fmp_meter.job("daily_13f_ingest"):
    n = H.refresh_cusips(["AAA", "BBB", "CCC", "DDD"])
with H._DB() as d:
    rows = {t: c for t, c in d.q("SELECT ticker, cusip FROM ticker_cusip").fetchall()}
assert rows == {"AAA": "123456789", "CCC": None}, rows                # BBB/DDD retried next run, not stored empty
assert n == 2, n
assert all(p.get("apikey") == "testkey-not-real" for _u, p in calls)

snap = fmp_meter.snapshot()["today"]
assert snap["by_job"] == {"daily_13f_ingest": 8}, snap["by_job"]      # AAA 2 + BBB 4 (1 + 3 retries) + CCC 1 + DDD 1 (error)
assert snap["http_429"] == 5 and snap["retried_ok"] == 1 and snap["gave_up_after_429"] == 1, snap

# A rerun only asks for the two that failed.
calls.clear()
script.update({"BBB": [R(200, [{"cusip": "987654321"}])], "DDD": [R(200, [{"cusip": "555555555"}])]})
with fmp_meter.job("daily_13f_ingest"):
    H.refresh_cusips(["AAA", "BBB", "CCC", "DDD"])
assert sorted(p["symbol"] for _u, p in calls) == ["BBB", "DDD"], calls

# An empty CUSIP row is re-checked after 7 days (not 90); a fresh one isn't.
with H._DB() as d:
    d.q("UPDATE ticker_cusip SET updated_at = %s WHERE ticker = %s", ("2026-01-01T00:00:00+00:00", "CCC"))
calls.clear()
script["CCC"] = [R(200, [{"cusip": "111111111"}])]
H.refresh_cusips(["AAA", "BBB", "CCC", "DDD"])
assert [p["symbol"] for _u, p in calls] == ["CCC"], calls

# Circuit breaker: 5 failures in a row stop the loop (a 429 storm or bad key must not stall the SEC ingest for hours).
calls.clear()
bad = [f"X{i}" for i in range(20)]
for t in bad:
    script[t] = [R(500)]
assert H.refresh_cusips(bad) == 0
assert len(calls) == 5, len(calls)
calls.clear()
H.refresh_splits(bad)
assert len(calls) == 5, len(calls)
# An FMP error body on a 200 is a failure, not an empty answer.
script["ERR"] = [R(200, {"Error Message": "Limit Reach"})]
assert H._fmp("profile", {"symbol": "ERR"}) is None
# Index constituents are cached for a day (every /api/holdings asked FMP twice before).
calls.clear()
script[None] = [R(200, [{"symbol": "AAPL"}, {"symbol": "MSFT"}])]
assert H._constituents("sp500-constituent") == ["AAPL", "MSFT"]
assert H._constituents("sp500-constituent") == ["AAPL", "MSFT"]
assert len(calls) == 1, calls

# /api/stats: public, carries totals only (no key, no tickers), labelled per route.
A._started = True
A.db.load_scan_stats = lambda: []
c = A.app.test_client()
r = c.get("/api/stats")
assert r.status_code == 200, r.status_code
j = r.get_json()["fmp"]
assert j["today"]["total"] == 23 and j["rate_per_min"] == 0 and j["pid"] == os.getpid(), j
assert "by_endpoint" not in j["today"], j
body = r.get_data(as_text=True)
assert "testkey-not-real" not in body and "AAA" not in body and "apikey" not in body, body
assert fmp_meter.current_job() == "route:/api/stats", fmp_meter.current_job()

# The scheduled entry point labels its calls as the ingest job (and doesn't crash with no DB/filers work).
seen = []
A._run_ingest_inner = lambda: seen.append(fmp_meter.current_job())
A._run_ingest()
assert seen == ["daily_13f_ingest"], seen
print("FMP METER OK")
