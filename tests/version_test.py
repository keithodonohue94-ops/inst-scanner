"""GET /api/version: public, no-store, only {service, commit, started_at}.
    python tests/version_test.py"""
import os
import sys
import tempfile

os.environ.pop("DATABASE_URL", None)
os.environ["INST_SQLITE_PATH"] = os.path.join(tempfile.mkdtemp(), "t.db")
os.environ["RENDER_GIT_COMMIT"] = "abc123"
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as A  # noqa: E402

A._started = True        # skip the lazy _startup() (DB init, 13F ingest thread, scheduler): this test is offline
c = A.app.test_client()
r = c.get("/api/version")
assert r.status_code == 200, r.status_code
assert r.headers["Cache-Control"] == "no-store", r.headers
j = r.get_json()
assert set(j) == {"service", "commit", "started_at"}, j
assert j["service"] == "inst-scanner" and j["commit"] == "abc123" and j["started_at"].endswith("Z"), j
assert c.head("/api/version").status_code == 200
assert c.get("/api/results").status_code == 401          # auth still enforced elsewhere
print("VERSION OK")
