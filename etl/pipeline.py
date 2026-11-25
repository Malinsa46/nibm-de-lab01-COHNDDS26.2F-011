import argparse
import os
import sys
import time
from datetime import date
from pathlib import Path

import psycopg

from extract import extract_trips, extract_zones
from load import load_trips, load_zones
from transform import clean_trips

DEFAULT_MONTH = "2024-01"
DEFAULT_DATA_DIR = Path(__file__).resolve().parent.parent / "data"


def parse_month(value: str) -> str:
    try:
        date.fromisoformat(f"{value}-01")
    except ValueError:
        raise argparse.ArgumentTypeError("month must be in YYYY-MM format") from None
    return value


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Append a month of Yellow Taxi trips.")
    parser.add_argument("--month", type=parse_month, default=DEFAULT_MONTH)
    parser.add_argument(
        "--data-dir", type=Path, default=os.environ.get("TAXI_DATA_DIR") or DEFAULT_DATA_DIR,
        help="absolute data directory (overrides TAXI_DATA_DIR)",
    )
    parser.add_argument("--source", type=Path, help="use a local Parquet file without downloading")
    parser.add_argument(
        "--zones-only", action="store_true",
        help="load only the taxi zone lookup (safe to repeat) and skip trips",
    )

    args = parser.parse_args(argv)
    if not args.data_dir.is_absolute():
        parser.error("the data directory must be an absolute path")
    if args.zones_only and args.source is not None:
        parser.error("--source selects a trip file and cannot be combined with --zones-only")
    args.download = args.source is None
    if args.download:
        args.source = args.data_dir / "raw" / "yellow_taxi" / f"yellow_tripdata_{args.month}.parquet"
    else:
        args.source = args.source.resolve()
    args.zones_source = args.data_dir / "raw" / "reference" / "taxi_zone_lookup.csv"
    return args


def _count(conn: psycopg.Connection, table: str) -> int:
    return conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def run_zones(args: argparse.Namespace) -> None:
    started = time.perf_counter()
    zones = extract_zones(args.zones_source, download=True)
    # `with connect()` = one transaction: COMMIT on success, ROLLBACK on error.
    with psycopg.connect(connect_timeout=10) as conn:
        changed = load_zones(conn, zones)
        total = _count(conn, "raw.taxi_zones")
    print(f"Source:   {args.zones_source} ({len(zones):,} zones)")
    print(f"Inserted: {changed:,} new or changed zones (table now holds {total:,})")
    print(f"Elapsed:  {time.perf_counter() - started:.1f}s")


def run_trips(args: argparse.Namespace) -> None:
    started = time.perf_counter()
    source = extract_trips(args.source, month=args.month, download=args.download)
    trips = clean_trips(source)
    with psycopg.connect(connect_timeout=10) as conn:
        before = _count(conn, "raw.yellow_taxi_trips")
        inserted = load_trips(conn, trips)
        after = _count(conn, "raw.yellow_taxi_trips")
        if after - before != inserted:
            # Raising inside the `with` rolls the whole load back.
            raise RuntimeError(
                f"count check failed: COPY reported {inserted:,} rows "
                f"but the table grew by {after - before:,}"
            )
    print(f"Source:   {args.source} ({source.height:,} rows read)")
    print(f"Accepted: {trips.height:,} rows ({source.height - trips.height:,} rejected)")
    print(f"Inserted: {inserted:,} rows (table now holds {after:,})")
    print(f"Elapsed:  {time.perf_counter() - started:.1f}s")


def run(args: argparse.Namespace) -> None:
    if args.zones_only:
        run_zones(args)
    else:
        run_trips(args)


def main() -> int:
    try:
        run(parse_args())
    except (NotImplementedError, OSError, ValueError, RuntimeError, psycopg.Error) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
