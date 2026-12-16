"""Do the drift checks still notice real breaks? Break every real taxi month on purpose and count how many are caught.

    python -m eval.drift_recall

Fewer false alarms are easy to get by looking away, so run this before and after any change to the drift checks.
"""
from collections import Counter

import duckdb

from datasentinel import detector, store
from demo import nyc_taxi
from eval.taxi_labels import RAW_2011
from eval.taxi_replay import SAMPLES

MONEY = ["fare_amount", "extra", "tip_amount", "tolls_amount", "total_amount", "trip_distance", "mta_tax"]
BREAKS = {**{f"amounts x{f}": [(f"mean:{c}", f"SELECT * REPLACE ({c} * {f} AS {c}) FROM t") for c in MONEY] for f in (100, 10, 5, 0.1, 0.01)},
          "60% of rows missing": [("volume", "SELECT * FROM t USING SAMPLE 40 PERCENT (bernoulli, 1)")],
          "80% of rows missing": [("volume", "SELECT * FROM t USING SAMPLE 20 PERCENT (bernoulli, 1)")],
          "loaded three times": [("volume", "SELECT * FROM t UNION ALL SELECT * FROM t UNION ALL SELECT * FROM t")]}


def main() -> None:
    con, db = duckdb.connect(), store.connect(":memory:")
    p = {"id": "p", "contract": {"columns": {c: {"type": t} for c, t in RAW_2011.items()}}}
    caught, total = Counter(), Counter()
    for i, month in enumerate(m for m in nyc_taxi.MONTHS if m >= "2011-01"):  # the layout these columns come from
        con.execute(f"CREATE OR REPLACE TABLE t AS SELECT {', '.join(f'CAST({c} AS {t}) AS {c}' for c, t in RAW_2011.items())} FROM '{SAMPLES}/yellow_{month}.parquet'")
        for name, cases in BREAKS.items() if i >= 2 else ():  # two months of history first
            for check, sql in cases:
                con.execute(f"CREATE OR REPLACE TABLE broken AS {sql}")
                total[name] += 1
                caught[name] += any(r["check"] == check and not r["passed"] for r in detector.check(con, db, p, "broken")[1])
        # then the real month becomes history; where it fails, a person accepts it, as in the replay
        results = detector.check(con, db, p, "t")[1]
        run = db.execute("INSERT INTO runs (pipeline, version, status, started_at) VALUES ('p', 1, 'success', ?)", (month,)).lastrowid
        db.executemany("INSERT INTO check_results (run_id, check_name, passed, observed, expected) VALUES (?, ?, ?, ?, '')",
                       [(run, r["check"], r["passed"], r["observed"]) for r in results])
        if not all(r["passed"] for r in results):
            db.execute("INSERT INTO drift_resets (pipeline, after_run, incident_id) VALUES ('p', ?, 1)", (run - 1,))
    print("\n".join(f"{name}: {caught[name]}/{total[name]} caught" for name in BREAKS))


if __name__ == "__main__":
    main()
