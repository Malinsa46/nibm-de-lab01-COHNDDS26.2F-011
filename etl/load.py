"""Load step: write cleaned rows to PostgreSQL. The caller owns the transaction."""

import polars as pl
from psycopg import Connection

from extract import ZoneRow

# Everything except trip_id (PostgreSQL generates it). This order is the
# contract between the DataFrame and the COPY statement.
TRIP_COLUMNS = (
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "pickup_location_id",
    "dropoff_location_id",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
)
MONEY_COLUMNS = ("fare_amount", "tip_amount", "total_amount")
CHUNK_ROWS = 100_000

COPY_TRIPS = (
    f"COPY raw.yellow_taxi_trips ({', '.join(TRIP_COLUMNS)}) "
    "FROM STDIN WITH (FORMAT csv)"
)

UPSERT_ZONE = """
INSERT INTO raw.taxi_zones AS z (location_id, borough, zone, service_zone)
VALUES (%s, %s, %s, %s)
ON CONFLICT (location_id) DO UPDATE
SET borough = EXCLUDED.borough,
    zone = EXCLUDED.zone,
    service_zone = EXCLUDED.service_zone
WHERE (z.borough, z.zone, z.service_zone)
      IS DISTINCT FROM (EXCLUDED.borough, EXCLUDED.zone, EXCLUDED.service_zone)
"""


def load_trips(conn: Connection, trips: pl.DataFrame) -> int:
    """Append accepted trips and return the number written.

    Uses COPY: one streamed statement instead of millions of INSERTs. The
    column list in COPY_TRIPS and the select() below use the same tuple, so
    the DataFrame can never drift out of order with the statement.

    This function does NOT commit. Everything it writes is part of the
    caller's transaction, so an error anywhere rolls the whole load back.
    """
    data = trips.select(
        [
            # Decimal -> text keeps "0.20" exact and sidesteps CSV-writer
            # differences between Polars versions.
            pl.col(name).cast(pl.String) if name in MONEY_COLUMNS else pl.col(name)
            for name in TRIP_COLUMNS
        ]
    )
    with conn.cursor() as cursor:
        with cursor.copy(COPY_TRIPS) as copy:
            # Chunking keeps memory flat: we never build one 300 MB string.
            for chunk in data.iter_slices(CHUNK_ROWS):
                copy.write(
                    chunk.write_csv(
                        include_header=False,
                        null_value="",  # unquoted empty field == NULL in COPY csv
                        datetime_format="%Y-%m-%d %H:%M:%S%.6f",
                    ).encode("utf-8")
                )
        return cursor.rowcount  # rows COPY reports; valid after the copy block ends


def load_zones(conn: Connection, zones: list[ZoneRow]) -> int:
    """Upsert zone lookup rows; return how many were inserted or changed.

    Safe to run any number of times: a key that already exists is updated only
    if a value actually differs, otherwise left untouched (counts as 0).
    """
    changed = 0
    with conn.cursor() as cursor:
        for zone in zones:
            cursor.execute(UPSERT_ZONE, tuple(zone))
            changed += cursor.rowcount
    return changed
