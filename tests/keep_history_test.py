"""insider-scanner #122: the 13F ingest keeps every quarter (no pruning), and holdings_view gives the same answer with
5 stored quarters as with the newest 3 (what the store held before), for each manager's latest, the default period
and an older period. Runs on SQLite (no DATABASE_URL).
    python tests/keep_history_test.py"""
import json
import os
import sys
import tempfile

os.environ.pop("DATABASE_URL", None)
TMP = tempfile.mkdtemp()
os.environ["INST_SQLITE_PATH"] = os.path.join(TMP, "five.db")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import holdings as H  # noqa: E402

QS = [("Q3 2025", "2025-09-30"), ("Q4 2025", "2025-12-31"), ("Q1 2026", "2026-03-31"), ("Q2 2026", "2026-06-30"),
      ("Q3 2026", "2026-09-30")]
CUSIP = {"AAA": "00000A10", "BBB": "00000B10", "XOM": "30231G1N"}
OLD_XOM = "30231G10"                     # XOM's CUSIP changed between Q1 and Q2 2026
MGRS = [(200 + i, f"MANAGER {i}") for i in range(4)]


def fill(path, quarters):
    H.SQLITE_PATH = path
    H.init_tables()
    with H._DB() as d:
        for t, c8 in CUSIP.items():
            d.q("INSERT INTO ticker_cusip (ticker, cusip, cusip8, name, updated_at) VALUES (%s,%s,%s,%s,%s)",
                (t, c8 + "0", c8, t, "x"))
        for cik, name in MGRS:
            for qi, (per, end) in enumerate(QS):
                if (per, end) not in quarters or (cik == 203 and qi == 4):    # manager 203 hasn't filed Q3 2026 yet
                    continue
                acc = f"{cik}-{qi}"
                base = 1000 * (cik - 199)
                pos = [(acc, cik, end, CUSIP["AAA"] + "0", CUSIP["AAA"], "AAA INC", "COM", base * (1 + qi), 10.0 * base * (1 + qi)),
                       (acc, cik, end, CUSIP["BBB"] + "0", CUSIP["BBB"], "BBB INC", "COM", base * (5 - qi), 20.0 * base * (5 - qi))]
                xc = OLD_XOM if qi <= 2 else CUSIP["XOM"]
                pos.append((acc, cik, end, xc + "0", xc, "EXXON MOBIL CORP", "COM", base, 100.0 * base))
                if cik == 201 and qi == 0:
                    pos = pos[:1]                                       # an old quarter with a different book
                tot = sum(p[8] for p in pos)
                d.q("""INSERT INTO inst_filings (accession, cik, filer, form, period_end, period, filed_date, total_value,
                       n_positions, top10_pct, tier, ingested_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (acc, cik, name, "13F-HR", end, per, end, tot, len(pos), 50.0, "diversified", "x"))
                for p in pos:
                    d.q("""INSERT INTO inst_positions (accession, cik, period_end, cusip, cusip8, issuer, title, shares, value)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""", p)


def view(path, period):
    H.SQLITE_PATH = path
    rows = H.holdings_view(set(CUSIP), period)
    return sorted(json.dumps(r, sort_keys=True) for r in rows)


five, three = os.path.join(TMP, "five.db"), os.path.join(TMP, "three.db")
fill(five, QS)
# "three" = what the store held before #122: each manager's newest 3 filings (203 holds Q4 2025..Q2 2026)
H.SQLITE_PATH = three
H.init_tables()
fill(three, QS)
with H._DB() as d:
    for cik, _ in MGRS:
        old = [r[0] for r in d.q("SELECT accession FROM inst_filings WHERE cik = %s ORDER BY period_end DESC",
                                 (cik,)).fetchall()][3:]
        for acc in old:
            d.q("DELETE FROM inst_positions WHERE accession = %s", (acc,))
            d.q("DELETE FROM inst_filings WHERE accession = %s", (acc,))

# 1. same answer: each manager's latest, the default period, and every period both stores can answer
H.SQLITE_PATH = five
p5 = H.available_periods()
H.SQLITE_PATH = three
p3 = H.available_periods()
assert [p["period"] for p in p5] == [q[0] for q in reversed(QS)], p5
assert H.default_period(p5) == H.default_period(p3) == "Q3 2026"
for per in (None, "Q3 2026", "Q2 2026"):
    a, b = view(five, per), view(three, per)
    assert a and a == b, (per, len(a), len(b))
# the oldest of the newest 3 quarters: the full store now has its real prior quarter (the pruned one had none)
q1_5 = [json.loads(r) for r in view(five, "Q1 2026")]
q1_3 = [json.loads(r) for r in view(three, "Q1 2026")]
assert {r["change"] for r in q1_3 if r["cik"] != 203} == {"New filer"}            # 203's oldest stored is Q4 2025
assert "New filer" not in {r["change"] for r in q1_5} and {r["prev_period"] for r in q1_5} == {"Q4 2025"}
assert [r for r in q1_5 if r["cik"] == 203] == [r for r in q1_3 if r["cik"] == 203]
xom = [json.loads(r) for r in view(five, "Q3 2026") if json.loads(r)["ticker"] == "XOM"]
assert xom and {r["change"] for r in xom} == {"Unchanged"}, [r["change"] for r in xom]      # CUSIP link still works
# an older quarter only the full store holds: answered from that quarter and the one before it
old = [json.loads(r) for r in view(five, "Q4 2025")]
assert old and {r["period"] for r in old} == {"Q4 2025"} and {r["prev_period"] for r in old} == {"Q3 2025"}, old[:1]
aaa = next(r for r in old if r["cik"] == 201 and r["ticker"] == "AAA")
assert aaa["change"] == "Added" and aaa["prev_shares"] == 2000
assert any(r["change"] == "Initiated" for r in old if r["cik"] == 201)                    # BBB: not in 201's Q3 2025

# 2. window_filings bounds what is read: newest 3 per manager, plus the requested older quarter and the 2 before it
H.SQLITE_PATH = five
with H._DB() as d:
    fl = d.q("""SELECT accession, cik, filer, period_end, period, filed_date, total_value, n_positions, top10_pct, tier
                FROM inst_filings ORDER BY cik, period_end DESC""").fetchall()
w = H.window_filings(fl, None)
assert sorted(f[0] for f in w if f[1] == 200) == ["200-2", "200-3", "200-4"]
assert sorted(f[0] for f in H.window_filings(fl, "Q4 2025") if f[1] == 200) == ["200-0", "200-1", "200-2", "200-3", "200-4"]

# 3. the ingest deletes nothing: a manager with 5 stored quarters keeps them all after an ingest that finds no new filing
class R:
    ok = True

    def __init__(self, body):
        self._b = body

    def json(self):
        return self._b


subs = {"name": "MANAGER 0", "filings": {"recent": {
    "form": ["13F-HR"] * 5, "filingDate": [q[1] for q in reversed(QS)],
    "accessionNumber": [f"200-{i}" for i in reversed(range(5))], "reportDate": [q[1] for q in reversed(QS)]}}}
st = H.ingest_filer("MANAGER 0", 200, lambda url, **k: R(subs), None, "https://data.sec.gov/submissions")
assert st["new_filings"] == 0, st
with H._DB() as d:
    n_f = d.q("SELECT COUNT(*) FROM inst_filings WHERE cik = 200").fetchone()[0]
    n_p = d.q("SELECT COUNT(*) FROM inst_positions WHERE cik = 200").fetchone()[0]
assert n_f == 5 and n_p == 15, (n_f, n_p)
src = open(H.__file__, encoding="utf-8").read()
assert "DELETE FROM inst_positions" not in src and "DELETE FROM inst_filings" not in src

# 4. store status reports positions per quarter (sizing, #122)
s = H.store_status()
assert s["positions_by_period"]["Q3 2025"] == 3 * 3 + 1 and s["positions_mb"] is None, s
z = H.store_sizes()
assert z["positions_by_period"] == s["positions_by_period"] and z["filings_by_period"]["Q3 2026"] == 3, z
assert set(z) == {"filings_by_period", "positions_by_period", "positions_mb"}          # counts only (public route)
print("KEEP HISTORY OK")
