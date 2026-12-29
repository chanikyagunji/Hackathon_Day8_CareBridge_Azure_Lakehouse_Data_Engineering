"""Azure SQL stand-in: published Gold loaded into SQLite, queries run from sql/queries.sql."""
import csv, re, sqlite3
from decimal import Decimal

from .core import ROOT
from .gold import published

TABLES = ["fact_appointment", "fact_visit", "fact_billing", "fact_payment", "bill_reconciliation",
          "dim_patient_history", "dim_clinic_history"]


def load(lake):
    db = lake.path("serving/carebridge.db")
    db.parent.mkdir(exist_ok=True)
    db.unlink(missing_ok=True)
    con = sqlite3.connect(db)
    for name in TABLES:
        df = published(lake, name)
        cols = df.columns
        rows = [[float(v) if isinstance(v, Decimal) else v for v in r] for r in df.collect()]
        con.execute(f"CREATE TABLE {name} ({','.join(cols)})")
        con.executemany(f"INSERT INTO {name} VALUES ({','.join('?' * len(cols))})", rows)
    con.commit()
    con.close()
    return db


def queries():
    text = (ROOT / "sql/queries.sql").read_text()
    parts = re.split(r"^-- name: (\w+)\n", text, flags=re.M)[1:]
    return dict(zip(parts[::2], parts[1::2]))


def run_queries(db, out_dir, as_of="2026-12-28 07:00:00", limit=40):
    out_dir.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(db)
    counts = {}
    for name, sql in queries().items():
        cur = con.execute(sql, {"as_of": as_of} if ":as_of" in sql else {})
        rows = cur.fetchall()
        counts[name] = len(rows)
        with (out_dir / f"{name}.csv").open("w", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow([d[0] for d in cur.description])
            w.writerows(rows[:limit])
    con.close()
    return counts
