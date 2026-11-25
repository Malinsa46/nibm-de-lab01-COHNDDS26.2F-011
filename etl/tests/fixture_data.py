"""A tiny TLC-shaped file with accepted AND discarded rows.

The prediction is written down BEFORE running any code:

 #  what the row is                                   verdict
 1  ordinary trip                                      accept
 2  negative fare, null passengers/tip, zone 999       accept (adjustment, nulls, unknown zone)
 3  null distance, fare 7.4999 -> 7.50                 accept (null is allowed, money rounds)
 4  pickup is null                                     REJECT
 5  dropoff is null                                    REJECT
 6  dropoff earlier than pickup                        REJECT
 7  distance -0.5                                      REJECT
 8  dropoff == pickup, distance 0                      accept (zero is not reversed/negative)
 9  starts 2023-12-31, file is January                 accept (month label != timestamps)

Prediction: 9 rows read, 5 accepted, 4 rejected, accepted fare sum 33.77.

Run `uv run --locked python tests/fixture_data.py` from etl/ to write the
Parquet file used for the manual repeat-run test.
"""

from datetime import datetime, timedelta
from pathlib import Path

import polars as pl

S = datetime(2024, 1, 2, 12, 0)
E = S + timedelta(minutes=15)

SCHEMA = {
    "VendorID": pl.Int32,
    "tpep_pickup_datetime": pl.Datetime("us"),
    "tpep_dropoff_datetime": pl.Datetime("us"),
    "passenger_count": pl.Int64,
    "trip_distance": pl.Float64,
    "RatecodeID": pl.Int64,  # unused by the pipeline; must be ignored
    "store_and_fwd_flag": pl.String,  # unused too
    "PULocationID": pl.Int32,
    "DOLocationID": pl.Int32,
    "payment_type": pl.Int64,
    "fare_amount": pl.Float64,
    "tip_amount": pl.Float64,
    "total_amount": pl.Float64,
}

ROWS = [
    (1, S, E, 1, 2.5, 1, "N", 161, 237, 1, 14.50, 3.00, 20.50),
    (2, S, E, None, 0.0, 1, "N", 999, 1, 2, -1.23, None, -1.23),
    (1, S, E, 1, None, 1, "N", 1, 1, 1, 7.4999, 0.2, 8.7551),
    (1, None, E, 1, 1.0, 1, "N", 1, 1, 1, 9.0, 1.0, 10.0),
    (1, S, None, 1, 1.0, 1, "N", 1, 1, 1, 9.0, 1.0, 10.0),
    (1, E, S, 1, 1.0, 1, "N", 1, 1, 1, 9.0, 1.0, 10.0),
    (1, S, E, 1, -0.5, 1, "N", 1, 1, 1, 9.0, 1.0, 10.0),
    (1, S, S, 1, 0.0, 1, "N", 1, 1, 1, 3.00, 0.0, 3.00),
    (1, datetime(2023, 12, 31, 23, 55), datetime(2024, 1, 1, 0, 10), 1, 4.0, 1, "N", 1, 1, 1, 10.00, 2.0, 12.0),
]

EXPECTED_SOURCE_ROWS = 9
EXPECTED_ACCEPTED = 5
EXPECTED_FARE_SUM = "33.77"


def tiny_source() -> pl.DataFrame:
    return pl.DataFrame(ROWS, schema=SCHEMA, orient="row")


if __name__ == "__main__":
    target = Path(__file__).parent / "fixtures" / "tiny_trips.parquet"
    target.parent.mkdir(exist_ok=True)
    tiny_source().write_parquet(target)
    print(f"wrote {target} ({EXPECTED_SOURCE_ROWS} rows)")
