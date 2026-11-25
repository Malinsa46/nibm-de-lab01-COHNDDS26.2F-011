from datetime import datetime
from decimal import Decimal

import polars as pl
import pytest

from fixture_data import (
    EXPECTED_ACCEPTED,
    EXPECTED_FARE_SUM,
    EXPECTED_SOURCE_ROWS,
    tiny_source,
)
from transform import OUTPUT_COLUMNS, clean_trips

S = datetime(2024, 1, 2, 12, 0)
E = datetime(2024, 1, 2, 12, 15)


def one_row(**overrides) -> pl.DataFrame:
    row = {
        "VendorID": [1],
        "tpep_pickup_datetime": [S],
        "tpep_dropoff_datetime": [E],
        "passenger_count": [1],
        "trip_distance": [1.0],
        "PULocationID": [1],
        "DOLocationID": [1],
        "payment_type": [1],
        "fare_amount": [5.0],
        "tip_amount": [1.0],
        "total_amount": [6.0],
    }
    row.update({key: [value] for key, value in overrides.items()})
    return pl.DataFrame(row)


def test_tiny_fixture_matches_the_written_prediction():
    source = tiny_source()
    trips = clean_trips(source)
    assert source.height == EXPECTED_SOURCE_ROWS
    assert trips.height == EXPECTED_ACCEPTED
    assert trips["fare_amount"].sum() == Decimal(EXPECTED_FARE_SUM)


def test_output_has_exactly_the_sql_columns_in_order():
    assert clean_trips(tiny_source()).columns == OUTPUT_COLUMNS


def test_missing_source_column_is_a_clear_error():
    with pytest.raises(ValueError, match="VendorID"):
        clean_trips(one_row().drop("VendorID"))


def test_reversed_timestamps_rejected_but_equal_timestamps_kept():
    assert clean_trips(one_row(tpep_pickup_datetime=E, tpep_dropoff_datetime=S)).height == 0
    assert clean_trips(one_row(tpep_dropoff_datetime=S)).height == 1


def test_negative_distance_rejected_zero_and_null_kept():
    assert clean_trips(one_row(trip_distance=-0.01)).height == 0
    assert clean_trips(one_row(trip_distance=0.0)).height == 1
    assert clean_trips(one_row(trip_distance=None)).height == 1


def test_negative_fare_survives_it_is_a_legitimate_adjustment():
    trips = clean_trips(one_row(fare_amount=-5.0, total_amount=-5.0))
    assert trips["fare_amount"].to_list() == [Decimal("-5.00")]


def test_money_is_rounded_to_cents_as_exact_decimals():
    trips = clean_trips(one_row(fare_amount=7.4999, tip_amount=0.2, total_amount=8.7551))
    assert trips["fare_amount"].to_list() == [Decimal("7.50")]
    assert trips["tip_amount"].to_list() == [Decimal("0.20")]
    assert trips["total_amount"].to_list() == [Decimal("8.76")]
    assert trips.schema["fare_amount"] == pl.Decimal(14, 2)


def test_outside_the_month_timestamps_are_kept():
    old = datetime(2023, 12, 31, 23, 55)
    trips = clean_trips(one_row(tpep_pickup_datetime=old, tpep_dropoff_datetime=S))
    assert trips["pickup_datetime"].to_list() == [old]


def test_text_timestamps_are_parsed_and_unparseable_ones_rejected():
    ok = clean_trips(one_row(tpep_pickup_datetime="2024-01-02 12:00:00",
                             tpep_dropoff_datetime="2024-01-02 12:15:00"))
    assert ok["pickup_datetime"].to_list() == [S]
    bad = clean_trips(one_row(tpep_pickup_datetime="not a time",
                              tpep_dropoff_datetime="2024-01-02 12:15:00"))
    assert bad.height == 0


def test_timezone_labels_are_dropped_without_shifting_the_clock():
    source = one_row().with_columns(
        pl.col("tpep_pickup_datetime").dt.replace_time_zone("America/New_York"),
        pl.col("tpep_dropoff_datetime").dt.replace_time_zone("America/New_York"),
    )
    trips = clean_trips(source)
    assert trips["pickup_datetime"].to_list() == [S]
    assert trips.schema["pickup_datetime"] == pl.Datetime("us")
