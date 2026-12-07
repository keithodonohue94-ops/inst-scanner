"""job_runs.py (insider-scanner #82) in inst-scanner: the file matches fund-scanner's, the 13F ingest is recorded
(ok / skipped when another worker holds it / error), the worker's start and the ingest schedule are stored.
    python tests/job_runs_test.py"""
import json, logging, os, sqlite3, sys, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
os.environ.pop("DATABASE_URL", None)
DBF = os.path.join(tempfile.mkdtemp(), "t.db")
os.environ["INST_SQLITE_PATH"] = DBF
sys.path.insert(0, ROOT)
import app as A  # noqa: E402
import job_runs as J  # noqa: E402

FUND = os.path.join(os.path.dirname(ROOT), "fund-scanner", "job_runs.py")
if os.path.exists(FUND):                    # both repos checked out side by side: the shared file must be identical
    assert open(FUND).read() == open(os.path.join(ROOT, "job_runs.py")).read(), "job_runs.py differs from fund-scanner's"

q = lambda sql: sqlite3.connect(DBF).execute(sql).fetchall()
assert J.SERVICE == "inst-scanner" and J._ready
assert q("SELECT job_id, status, service FROM job_runs") == [("_startup", "ok", "inst-scanner")]   # this worker's start

# the ingest: a fake run, then a second call while it "runs" is skipped, then a failing filer is an error
calls = []
A._run_ingest_inner = lambda: calls.append(1) or None
assert J.run_tracked("daily_13f_ingest", A._run_ingest) is None
A._run_ingest_inner = lambda: {"status": "skipped", "reason": "an ingest is already running in another worker"}
J.run_tracked("daily_13f_ingest", A._run_ingest)
def fail():
    logging.getLogger("app").exception("ingest %s", "Some Fund")
A._run_ingest_inner = fail
J.run_tracked("daily_13f_ingest", A._run_ingest)
st = [r[0] for r in q("SELECT status FROM job_runs WHERE job_id = 'daily_13f_ingest' ORDER BY id")]
assert st == ["ok", "skipped", "error"], st
assert all(r[0] == "inst-scanner" for r in q("SELECT service FROM job_runs"))

# lazy startup: the scheduler's job is wrapped and its schedule stored (UTC, 10:00 and 23:00)
import holdings  # noqa: E402
holdings.store_status = lambda: {"filings": 1}          # not empty: no initial ingest thread
captured = {}
import apscheduler.schedulers.background as BG  # noqa: E402
orig_start = BG.BackgroundScheduler.start
def fake_start(self, *a, **k):
    captured["jobs"] = {j.id: j.func.__name__ for j in self.get_jobs()}
BG.BackgroundScheduler.start = fake_start
A._startup()
BG.BackgroundScheduler.start = orig_start
assert captured["jobs"] == {"daily_13f_ingest": "tracked_daily_13f_ingest"}, captured
row = q("SELECT trigger, active FROM job_schedules WHERE service = 'inst-scanner' AND job_id = 'daily_13f_ingest'")
spec = json.loads(row[0][0])
assert spec == {"type": "cron", "fields": {"hour": "10,23", "minute": "0"}, "tz": "UTC"} and row[0][1] == 1, row
print("JOB RUNS OK")
