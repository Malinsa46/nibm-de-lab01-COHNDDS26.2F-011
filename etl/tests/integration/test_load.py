from decimal import Decimal

import polars as pl
import psycopg
import pytest

from extract import ZoneRow
from fixture_data import EXPECTED_ACCEPTED, EXPECTED_FARE_SUM, tiny_source
from load import load_trips, load_zones
from transform import clean_trips


def count(table: str) -> int:
    with psycopg.connect(connect_timeout=5) as conn:
        return conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_copy_appends_exactly_the_accepted_rows(fixture_db):
    trips = clean_trips(tiny_source())
    with psycopg.connect(connect_timeout=5) as conn:
        written = load_trips(conn, trips)

    assert written == trips.height == EXPECTED_ACCEPTED
    assert count("raw.yellow_taxi_trips") == EXPECTED_ACCEPTED
    with psycopg.connect(connect_timeout=5) as conn:
        total, invalid, negative = conn.execute(
            """
            SELECT sum(fare_amount),
                   count(*) FILTER (WHERE dropoff_datetime < pickup_datetime OR trip_distance < 0),
                   count(*) FILTER (WHERE fare_amount < 0)
            FROM raw.yellow_taxi_trips
            """
        ).fetchone()
    assert total == Decimal(EXPECTED_FARE_SUM)
    assert invalid == 0
    assert negative == 1  # the legitimate negative fare survived the whole trip


def test_loading_the_same_trips_twice_appends_twice(fixture_db):
    trips = clean_trips(tiny_source())
    for _ in range(2):
        with psycopg.connect(connect_timeout=5) as conn:
            load_trips(conn, trips)
    assert count("raw.yellow_taxi_trips") == 2 * EXPECTED_ACCEPTED
    with psycopg.connect(connect_timeout=5) as conn:
        distinct_ids = conn.execute(
            "SELECT count(DISTINCT trip_id) FROM raw.yellow_taxi_trips"
        ).fetchone()[0]
    assert distinct_ids == 2 * EXPECTED_ACCEPTED  # same trip, new surrogate key each time


def test_failed_copy_rolls_back_everything_in_the_transaction(fixture_db):
    good = clean_trips(tiny_source())
    with psycopg.connect(connect_timeout=5) as conn:
        load_trips(conn, good)
    before = count("raw.yellow_taxi_trips")
    assert before == EXPECTED_ACCEPTED

    # One extra row that breaks NOT NULL on dropoff_datetime, placed LAST so
    # plenty of good rows have already been streamed when COPY fails.
    broken_row = good.head(1).with_columns(
        pl.lit(None, dtype=pl.Datetime("us")).alias("dropoff_datetime")
    )
    bad = pl.concat([good, broken_row])

    with pytest.raises(psycopg.Error):
        with psycopg.connect(connect_timeout=5) as conn:  # one transaction
            load_trips(conn, good)  # succeeds inside the transaction...
            load_trips(conn, bad)  # ...this one raises -> ROLLBACK of both

    assert count("raw.yellow_taxi_trips") == before


def test_zone_loads_can_be_repeated_and_apply_changes(fixture_db):
    zones = [
        ZoneRow(1, "EWR", "Newark Airport", "EWR"),
        ZoneRow(2, "Queens", "Jamaica Bay", "Boro Zone"),
        ZoneRow(3, "Bronx", "Allerton/Pelham Gardens", None),
    ]
    with psycopg.connect(connect_timeout=5) as conn:
        assert load_zones(conn, zones) == 3
    with psycopg.connect(connect_timeout=5) as conn:
        assert load_zones(conn, zones) == 0  # seen again: no error, no change
    assert count("raw.taxi_zones") == 3

    renamed = [zones[0], zones[1]._replace(zone="Jamaica Bay (renamed)"), zones[2]]
    with psycopg.connect(connect_timeout=5) as conn:
        assert load_zones(conn, renamed) == 1
    with psycopg.connect(connect_timeout=5) as conn:
        zone = conn.execute("SELECT zone FROM raw.taxi_zones WHERE location_id = 2").fetchone()[0]
    assert zone == "Jamaica Bay (renamed)"
    assert count("raw.taxi_zones") == 3
