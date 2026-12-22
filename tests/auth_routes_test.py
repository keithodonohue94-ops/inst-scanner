"""Every /api/ route needs the Osprey login token except PUBLIC_PATHS (insider-scanner #44).
    python tests/auth_routes_test.py"""
import os
import sys
import tempfile

os.environ.pop("DATABASE_URL", None)
os.environ["INST_SQLITE_PATH"] = os.path.join(tempfile.mkdtemp(), "t.db")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as A  # noqa: E402

A._started = True        # skip the lazy _startup() (DB init, 13F ingest thread, scheduler): this test is offline
assert A.PUBLIC_PATHS == {"/api/health", "/api/version", "/api/stats"}, A.PUBLIC_PATHS
c = A.app.test_client()
checked = 0
for rule in A.app.url_map.iter_rules():
    path = rule.rule
    if not path.startswith("/api/") or path in A.PUBLIC_PATHS:
        continue
    url = path.replace("<int:universe_id>", "1").replace("<", "").replace(">", "")
    for m in sorted(rule.methods - {"HEAD", "OPTIONS"}):
        for h in ({}, {"Authorization": "Bearer wrong"}):
            r = c.open(url, method=m, headers=h)
            assert r.status_code == 401, f"{m} {path} -> {r.status_code} with headers {h}"
        checked += 1
for p in ("/api/reset-baseline", "/api/db-check", "/api/verify-ciks", "/api/test-institution"):
    assert any(r.rule == p for r in A.app.url_map.iter_rules()), p
assert c.post("/api/reset-baseline?keep_period=Q4+2025").status_code == 401
assert c.get("/api/__no_such_route__").status_code == 401
ok = {"Authorization": f"Bearer {A._VALID_TOKEN}"}
assert c.get("/api/__no_such_route__", headers=ok).status_code == 404       # past auth, then routing
assert c.get("/api/version").status_code == 200

# ── read-only agent key (#159 item 6): GET on the allowlist only; anything else with it is 403; short / unset never matches ──
KEY = "k" * 24
os.environ["AGENT_READ_KEY"] = "  " + KEY + "\n"
ag = {"Authorization": f"Bearer {KEY}"}
calls = []
A.holdings._fmp = lambda *a, **k: calls.append(a) or [{"symbol": "AAA"}]     # would be an FMP call
A.holdings._CONSTITUENTS.clear()
A.holdings.init_tables()
r = c.get("/api/holdings", headers=ag)
assert r.status_code == 200 and r.get_json().get("status") in ("ok", "no_data"), (r.status_code, r.data[:200])
assert not calls, calls                                                       # the agent key never starts an FMP call
assert c.get("/api/ingest", headers=ag).status_code == 200
n403 = 0
for rule in A.app.url_map.iter_rules():
    path = rule.rule
    if not path.startswith("/api/") or path in A.PUBLIC_PATHS:
        continue
    url = path.replace("<int:universe_id>", "1").replace("<", "").replace(">", "")
    for m in sorted(rule.methods - {"HEAD", "OPTIONS"}):
        if m == "GET" and path in A.AGENT_READ_PATHS:
            continue
        assert c.open(url, method=m, headers=ag).status_code == 403, f"{m} {path} with the agent key"
        n403 += 1
assert c.post("/api/ingest", headers=ag).status_code == 403
for bad in ("", "short"):
    os.environ["AGENT_READ_KEY"] = bad
    assert c.get("/api/holdings", headers={"Authorization": f"Bearer {bad}"}).status_code == 401
os.environ.pop("AGENT_READ_KEY", None)
assert c.get("/api/holdings", headers=ag).status_code == 401
r = c.get("/api/holdings", headers=ok)                                        # Keith's login still reads the constituents
assert r.status_code == 200 and calls, calls                                  # (so the agent-key check above was a real one)
print(f"ok: {checked} route/method pairs require the token; agent key: {len(A.AGENT_READ_PATHS)} GETs allowed, {n403} refused (403)")
