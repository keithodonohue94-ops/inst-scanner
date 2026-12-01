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
print(f"ok: {checked} route/method pairs require the token")
