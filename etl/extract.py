"""Extract step: get raw bytes from disk (or the TLC CDN) into memory.

Nothing here decides which rows are *valid*. That is transform.py's job.
"""

import csv
import os
import shutil
import tempfile
from pathlib import Path
from typing import NamedTuple
from urllib.request import urlopen

import polars as pl

TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
TIMEOUT_SECONDS = 30


class ZoneRow(NamedTuple):
    """One typed row of the taxi zone lookup (matches raw.taxi_zones)."""

    location_id: int
    borough: str
    zone: str
    service_zone: str | None


def _download(url: str, destination: Path) -> None:
    """Download *url* so that `destination` only ever holds a COMPLETE file.

    1. Stream into a temporary ".part" file in the same directory.
    2. Only when the whole download succeeded, os.replace() it onto the final
       name. A rename inside one directory is atomic, so another process (or
       a rerun after a crash) never sees a half-written Parquet file.
    3. On any failure, delete the partial file and re-raise.
    """
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        dir=destination.parent, prefix=f"{destination.name}.", suffix=".part"
    )
    temp_path = Path(temp_name)
    try:
        with os.fdopen(fd, "wb") as out, urlopen(url, timeout=TIMEOUT_SECONDS) as response:
            shutil.copyfileobj(response, out)
        os.replace(temp_path, destination)
    except BaseException:
        temp_path.unlink(missing_ok=True)
        raise


def _ensure_local_file(path: Path, url: str, *, download: bool) -> None:
    if path.exists():
        return
    if not download:
        # An explicit --source is a promise by the user. Never silently
        # replace it with something downloaded.
        raise FileNotFoundError(f"source file not found: {path}")
    _download(url, path)


def extract_trips(source: Path, *, month: str, download: bool) -> pl.DataFrame:
    """Read a local Parquet file, downloading the requested month if allowed."""
    _ensure_local_file(source, TRIP_URL.format(month=month), download=download)
    return pl.read_parquet(source)


def extract_zones(source: Path, *, download: bool = True) -> list[ZoneRow]:
    """Read the taxi zone lookup CSV into typed rows (one per location ID)."""
    _ensure_local_file(source, ZONE_URL, download=download)

    zones: list[ZoneRow] = []
    seen: set[int] = set()
    # utf-8-sig silently drops a byte-order mark if the file has one.
    with source.open(newline="", encoding="utf-8-sig") as handle:
        for record in csv.DictReader(handle):
            location_id = int(record["LocationID"])
            if location_id in seen:
                raise ValueError(f"duplicate LocationID {location_id} in {source}")
            seen.add(location_id)
            zones.append(
                ZoneRow(
                    location_id=location_id,
                    borough=record["Borough"].strip(),
                    zone=record["Zone"].strip(),
                    service_zone=record["service_zone"].strip() or None,
                )
            )
    return zones
