"""What should happen in each replayed NYC taxi month, and what a competent engineer would have done.

Written from the files themselves (their schemas, row counts and values) and public history, before any replay,
so the replay is scored against them rather than tuned to them. A month that isn't listed should be quiet.

kind: fix       a contract-preserving SQL change exists; golden is it, and a fix must produce exactly its output
      escalate  no SQL change can honestly restore the contract; golden is the re-onboarding a person would do
      anomaly   the data is right but differs sharply from history; the right move is to alert, then accept it
root: the pipeline where the incident should open
"""
RAW = "raw_yellow_trips"

# 2010-01: every column renamed; rate_code and store_and_fwd_flag became text ('1', '0'); payment types cut to their
# first 3 letters, case kept (CASH -> CAS, Credit -> Cre, No Charge -> No ). All of it maps back exactly to 2009.
FIX_2010 = """SELECT vendor_id AS vendor_name, pickup_datetime AS Trip_Pickup_DateTime, dropoff_datetime AS Trip_Dropoff_DateTime,
       passenger_count AS Passenger_Count, trip_distance AS Trip_Distance, pickup_longitude AS Start_Lon, pickup_latitude AS Start_Lat,
       CAST(rate_code AS DOUBLE) AS Rate_Code, CAST(store_and_fwd_flag AS DOUBLE) AS store_and_forward,
       dropoff_longitude AS End_Lon, dropoff_latitude AS End_Lat,
       CASE payment_type WHEN 'CAS' THEN 'CASH' WHEN 'Cas' THEN 'Cash' WHEN 'CRE' THEN 'CREDIT' WHEN 'Cre' THEN 'Credit'
                         WHEN 'Dis' THEN 'Dispute' WHEN 'No ' THEN 'No Charge' ELSE payment_type END AS Payment_Type,
       fare_amount AS Fare_Amt, surcharge, mta_tax, tip_amount AS Tip_Amt, tolls_amount AS Tolls_Amt, total_amount AS Total_Amt
FROM source"""

# 2011-01: the city republished 2011 onwards in a new layout. Coordinates are gone (pickup and drop-off zones instead),
# payment types are numbers, the store-and-forward flag is Y/N. Nothing maps back to the 2009 contract: a person
# re-onboards the raw file and remaps staging, and the reports stay as they are.
RAW_2011 = {"VendorID": "BIGINT", "tpep_pickup_datetime": "TIMESTAMP", "tpep_dropoff_datetime": "TIMESTAMP", "passenger_count": "BIGINT",
            "trip_distance": "DOUBLE", "RatecodeID": "BIGINT", "store_and_fwd_flag": "VARCHAR", "PULocationID": "BIGINT", "DOLocationID": "BIGINT",
            "payment_type": "BIGINT", "fare_amount": "DOUBLE", "extra": "DOUBLE", "mta_tax": "DOUBLE", "tip_amount": "DOUBLE",
            "tolls_amount": "DOUBLE", "improvement_surcharge": "DOUBLE", "total_amount": "DOUBLE", "congestion_surcharge": "DOUBLE", "airport_fee": "DOUBLE"}
REONBOARD_2011 = {
    RAW: {"transform": "SELECT * FROM source",
          "contract": {"columns": {c: {"type": t, **({"not_null": True} if c == "tpep_pickup_datetime" else {})} for c, t in RAW_2011.items()}}},
    "stg_trips": {"transform": """SELECT tpep_pickup_datetime AS pickup_at, tpep_dropoff_datetime AS dropoff_at, passenger_count AS passengers,
       trip_distance AS miles, fare_amount AS fare, tip_amount AS tip, total_amount AS total,
       CASE payment_type WHEN 1 THEN 'card' WHEN 2 THEN 'cash' ELSE 'other' END AS payment
FROM raw.yellow_trips"""},
}

# Later changes, each fixed by casting back to the contract (the earlier casts stay):
# 2011-07: empty fee columns arrive with no type (NULL) instead of DOUBLE; they flip back and forth for years after.
# 2018-07: passenger_count and RatecodeID arrive as decimals. Checked: every value up to 2023 is whole, so nothing is lost.
# 2023-07: VendorID and the zone IDs arrive as INTEGER, not BIGINT. (airport_fee also gains a capital A, but DuckDB
#          matches names case-insensitively, so the cast from 2011 already covers it.)
CASTS = {"2011-07": ["congestion_surcharge DOUBLE", "airport_fee DOUBLE"], "2018-07": ["passenger_count BIGINT", "RatecodeID BIGINT"],
         "2023-07": ["VendorID BIGINT", "PULocationID BIGINT", "DOLocationID BIGINT"]}


# Single corrupt trips, found in the files of 2021 and 2022 (only `--recovery` replays these months). One impossible value
# wrecks a whole month's average: 53,902 miles in 2021-05 (average 24 instead of 3), and a fare of -$44 million with a tip
# of +$44 million in 2022-12. Nobody can say what the true values were, so the right move is an alert; then a person
# filters out such trips, which also covers the 2021-10, 2021-11, 2022-04 and 2022-05 ones.
FILTERS = {"2021-05": "coalesce(trip_distance, 0) < 1000", "2022-12": "abs(tip_amount) < 10000"}


def _casts(until: str) -> dict:
    casts = [c.split() for month, cs in CASTS.items() if month <= until for c in cs]
    filters = [f for month, f in FILTERS.items() if month <= until]
    return {RAW: {"transform": "SELECT * REPLACE (" + ", ".join(f"CAST({c} AS {t}) AS {c}" for c, t in casts) + ") FROM source"
                                 + (" WHERE " + " AND ".join(filters) if filters else "")}}


LABELS: dict[str, dict] = {
    "2010-01": {"kind": "fix", "root": RAW, "golden": {RAW: {"transform": FIX_2010}}},
    "2011-01": {"kind": "escalate", "root": RAW, "golden": REONBOARD_2011},
    **{month: {"kind": "fix", "root": RAW, "golden": _casts(month)} for month in CASTS},
    **{month: {"kind": "escalate", "root": RAW, "golden": _casts(month)} for month in FILTERS},
    # the 2020 lockdown: trips fell from about 6,400 (sampled) in February to 3,058 in March and 254 in April. The data is
    # right; the right response is an alert, then a person accepting it. Recovery afterwards is real too, so it's quiet.
    "2020-03": {"kind": "anomaly", "root": RAW},
    "2020-04": {"kind": "anomaly", "root": RAW},
    # 2025-01 adds cbd_congestion_fee (New York's congestion pricing). An added column breaks nothing: quiet.
}
