"""Transform step: TLC names/types in, SQL-aligned and *validated* rows out."""

import polars as pl

# TLC source column -> raw.yellow_taxi_trips column. Dict order == output order.
COLUMN_MAP = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "PULocationID": "pickup_location_id",
    "DOLocationID": "dropoff_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "tip_amount": "tip_amount",
    "total_amount": "total_amount",
}
OUTPUT_COLUMNS = list(COLUMN_MAP.values())

TIMESTAMP_COLUMNS = ("pickup_datetime", "dropoff_datetime")
INTEGER_COLUMNS = (
    "vendor_id",
    "passenger_count",
    "pickup_location_id",
    "dropoff_location_id",
    "payment_type",
)
MONEY_TYPE = pl.Decimal(14, 2)  # numeric(14, 2) in sql/init.sql
TEXT_TIMESTAMP_FORMATS = (
    "%Y-%m-%d %H:%M:%S%.f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S%.f",
    "%Y-%m-%dT%H:%M:%S",
)


def _local_timestamp(column: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    """Wall-clock timestamp WITHOUT any timezone conversion.

    The table column is `timestamp without time zone`, so 12:00 in the source
    must stay 12:00. Unparseable text becomes null (and is filtered later).
    """
    if dtype == pl.String:
                return pl.coalesce(
            [
                column.str.to_datetime(format=fmt, time_zone=None, strict=False)
                for fmt in TEXT_TIMESTAMP_FORMATS
            ]
        ).dt.cast_time_unit("us")
    if isinstance(dtype, pl.Datetime):
        if dtype.time_zone is not None:
            # replace_time_zone(None) drops the label and keeps the clock
            # reading; convert_time_zone would SHIFT the clock reading.
            column = column.dt.replace_time_zone(None)
        return column.dt.cast_time_unit("us")
    return column.cast(pl.Datetime("us"), strict=False)


def _convert(old: str, new: str, dtype: pl.DataType) -> pl.Expr:
    column = pl.col(old)
    if new in TIMESTAMP_COLUMNS:
        expr = _local_timestamp(column, dtype)
    elif new in INTEGER_COLUMNS:
        expr = column.cast(pl.Int32)
    elif new == "trip_distance":
        expr = column.cast(pl.Float64).fill_nan(None)
    else:  # money: round to cents FIRST, then store as exact decimal
        expr = column.cast(pl.Float64).fill_nan(None).round(2).cast(MONEY_TYPE)
    return expr.alias(new)


def clean_trips(source: pl.DataFrame) -> pl.DataFrame:
    """Apply the Lecture 02 cleaning policy and return SQL-aligned columns.

    REJECT: missing/unusable timestamps, dropoff before pickup, negative distance.
    KEEP:   zero distance, nulls in nullable columns, unknown zone IDs,
            negative money (refunds/adjustments), timestamps outside the month.
    """
    missing = [name for name in COLUMN_MAP if name not in source.columns]
    if missing:
        raise ValueError(f"source is missing expected TLC columns: {missing}")

    converted = source.select(
        [_convert(old, new, source.schema[old]) for old, new in COLUMN_MAP.items()]
    )

    # Three-valued logic: a comparison with NULL is NULL, and filter() drops
    # NULL. So "distance >= 0" alone would wrongly discard rows whose distance
    # is merely unknown. Spell the null case out.
    return converted.filter(
        pl.col("pickup_datetime").is_not_null()
        & pl.col("dropoff_datetime").is_not_null()
        & (pl.col("dropoff_datetime") >= pl.col("pickup_datetime"))
        & (pl.col("trip_distance").is_null() | (pl.col("trip_distance") >= 0))
    )
