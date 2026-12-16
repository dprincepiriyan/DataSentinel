"""Customer A: NYC yellow taxi trips, the city's real public data, replayed month by month.

    python -m demo.nyc_taxi prepare [--out data/nyc_taxi/samples]   # one-off download, about 6 GB, keeps about 2 MB
    python -m demo.nyc_taxi onboard [--pipelines data/nyc_taxi/pipelines]  # the pipelines, as written in January 2009

The files really changed over the years (renamed columns, coordinates replaced by zone IDs, types flipping between
integer and decimal, a capital letter added to a column name, new fee columns), so replaying them tests DataSentinel
on schema changes nobody made up.
"""
import argparse
import time
from pathlib import Path

import duckdb
import httpx

from datasentinel import registry

URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{}.parquet"
# shortcut: January and July of every year plus the first half of 2020 (about 6 GB to download); every month is about
# 33 GB, worth doing where downloads are fast, such as Colab
MONTHS = sorted({f"{y}-{m}" for y in range(2009, 2026) for m in ("01", "07")} | {f"2020-{m:02d}" for m in range(2, 7)})
# the recovery after the lockdown, month by month: never replayed before the drift checks were final (about 1 GB more)
RECOVERY = [m for y in (2020, 2021, 2022) for m in (f"{y}-{n:02d}" for n in range(1, 13)) if m > "2020-06" and m not in MONTHS]
PAUSE = 20     # seconds between files: the server blocks clients that download too fast
SAMPLE = 1000  # keep 1 row in this many: small enough to replay quickly, and row counts keep their real proportions


def prepare(out: Path, months: list[str] = MONTHS) -> None:
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    for month in months:
        path = out / f"yellow_{month}.parquet"
        if path.exists():
            continue
        full, tmp = path.with_suffix(".full"), path.with_suffix(".tmp")
        # one plain download per file: reading it remotely makes hundreds of small requests, which the server blocks
        try:
            with httpx.stream("GET", URL.format(month), timeout=60) as response, full.open("wb") as f:
                if response.status_code != 200:
                    raise SystemExit(f"{month}: the server answered {response.status_code}. It limits heavy downloads: run this again later, it resumes where it stopped.")
                for chunk in response.iter_bytes(1 << 20):
                    f.write(chunk)
        except httpx.HTTPError as e:
            full.unlink(missing_ok=True)
            raise SystemExit(f"{month}: the download failed ({e}). Run this again, it resumes where it stopped.") from None
        # a hash of the row number picks the sample: the same rows on every machine and with any number of threads
        con.execute(f"""COPY (SELECT * EXCLUDE (file_row_number) FROM read_parquet('{full}', file_row_number = true)
                        WHERE hash(file_row_number) % {SAMPLE} = 0 ORDER BY file_row_number) TO '{tmp}' (FORMAT parquet)""")
        full.unlink()
        tmp.rename(path)
        print(month, con.execute(f"SELECT count(*) FROM '{path}'").fetchone()[0], "rows", flush=True)
        time.sleep(PAUSE)


# What the customer's engineer wrote on day one, from January 2009 alone: the raw file as it arrives, a staging table
# with stable names (so reports never see the source's naming), and two reports.
RAW_2009 = {"vendor_name": "VARCHAR", "Trip_Pickup_DateTime": "VARCHAR", "Trip_Dropoff_DateTime": "VARCHAR", "Passenger_Count": "BIGINT",
            "Trip_Distance": "DOUBLE", "Start_Lon": "DOUBLE", "Start_Lat": "DOUBLE", "Rate_Code": "DOUBLE", "store_and_forward": "DOUBLE",
            "End_Lon": "DOUBLE", "End_Lat": "DOUBLE", "Payment_Type": "VARCHAR", "Fare_Amt": "DOUBLE", "surcharge": "DOUBLE",
            "mta_tax": "DOUBLE", "Tip_Amt": "DOUBLE", "Tolls_Amt": "DOUBLE", "Total_Amt": "DOUBLE"}
STAGING_2009 = """SELECT CAST(Trip_Pickup_DateTime AS TIMESTAMP) AS pickup_at,
       CAST(Trip_Dropoff_DateTime AS TIMESTAMP) AS dropoff_at,
       Passenger_Count AS passengers,
       Trip_Distance AS miles,
       Fare_Amt AS fare,
       Tip_Amt AS tip,
       Total_Amt AS total,
       CASE lower(Payment_Type) WHEN 'cash' THEN 'cash' WHEN 'credit' THEN 'card' ELSE 'other' END AS payment
FROM raw.yellow_trips"""


def pipelines(drop: str) -> list[dict]:
    owner = {"owner": "city-analytics", "criticality": "high"}
    return [
        {"id": "raw_yellow_trips", **owner, "source": {"type": "file", "path": drop}, "target": "raw.yellow_trips",
         "contract": {"columns": {c: {"type": t, **({"not_null": True} if c == "Trip_Pickup_DateTime" else {})} for c, t in RAW_2009.items()}}},
        {"id": "stg_trips", **owner, "source": {"type": "warehouse"}, "depends_on": ["raw_yellow_trips"], "target": "staging.trips",
         "transform": STAGING_2009,
         "contract": {"columns": {"pickup_at": {"type": "TIMESTAMP", "not_null": True}, "dropoff_at": {"type": "TIMESTAMP"},
                                  "passengers": {"type": "BIGINT"}, "miles": {"type": "DOUBLE"}, "fare": {"type": "DOUBLE"},
                                  "tip": {"type": "DOUBLE"}, "total": {"type": "DOUBLE"},
                                  "payment": {"type": "VARCHAR", "not_null": True, "accepted": ["cash", "card", "other"]}}}},
        {"id": "daily_trips", "owner": "city-analytics", "criticality": "medium", "source": {"type": "warehouse"}, "depends_on": ["stg_trips"],
         "target": "marts.daily_trips",
         "transform": "SELECT CAST(pickup_at AS DATE) AS day, count(*) AS trips, sum(total) AS revenue, avg(miles) AS avg_miles\nFROM staging.trips GROUP BY ALL",
         "contract": {"columns": {"day": {"type": "DATE", "not_null": True, "unique": True}, "trips": {"type": "BIGINT"},
                                  "revenue": {"type": "DOUBLE"}, "avg_miles": {"type": "DOUBLE"}}}},
        {"id": "payment_mix", "owner": "finance", "criticality": "medium", "source": {"type": "warehouse"}, "depends_on": ["stg_trips"],
         "target": "marts.payment_mix",
         "transform": "SELECT payment, count(*) AS trips, sum(total) AS revenue\nFROM staging.trips GROUP BY ALL",
         "contract": {"columns": {"payment": {"type": "VARCHAR", "not_null": True, "unique": True}, "trips": {"type": "BIGINT"},
                                  "revenue": {"type": "DOUBLE"}}}},
    ]


def onboard(pipelines_dir: Path, drop: Path) -> None:
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    for p in pipelines(str(drop)):
        (pipelines_dir / f"{p['id']}.yaml").write_text(registry.dump(p))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["prepare", "onboard"])
    parser.add_argument("--out", default="data/nyc_taxi/samples", type=Path)
    parser.add_argument("--pipelines", default="data/nyc_taxi/pipelines", type=Path)
    parser.add_argument("--drop", default="data/nyc_taxi/drop/yellow_trips.parquet", type=Path, help="where the monthly file arrives")
    parser.add_argument("--recovery", action="store_true", help="prepare: also every month from mid-2020 to 2022")
    args = parser.parse_args()
    prepare(args.out, MONTHS + RECOVERY * args.recovery) if args.command == "prepare" else onboard(args.pipelines, args.drop)
