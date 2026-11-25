import io
from pathlib import Path

import polars as pl
import pytest

import extract
from extract import ZoneRow, extract_trips, extract_zones
from fixture_data import tiny_source

MONTH = "2024-01"


def parquet_bytes() -> bytes:
    buffer = io.BytesIO()
    tiny_source().write_parquet(buffer)
    return buffer.getvalue()


def test_existing_local_file_is_read_without_any_download(tmp_path, monkeypatch):
    path = tmp_path / "trips.parquet"
    tiny_source().write_parquet(path)
    monkeypatch.setattr(extract, "urlopen", lambda *a, **k: pytest.fail("must not download"))
    frame = extract_trips(path, month=MONTH, download=True)
    assert isinstance(frame, pl.DataFrame)
    assert frame.height == 9


def test_missing_explicit_source_is_an_error_not_a_download(tmp_path, monkeypatch):
    monkeypatch.setattr(extract, "urlopen", lambda *a, **k: pytest.fail("must not download"))
    with pytest.raises(FileNotFoundError):
        extract_trips(tmp_path / "nope.parquet", month=MONTH, download=False)


def test_missing_default_file_is_downloaded_with_timeout_and_published(tmp_path, monkeypatch):
    calls = []

    def fake_urlopen(url, timeout=None):
        calls.append((url, timeout))
        return io.BytesIO(parquet_bytes())

    monkeypatch.setattr(extract, "urlopen", fake_urlopen)
    target = tmp_path / "raw" / "yellow_taxi" / "yellow_tripdata_2024-01.parquet"
    frame = extract_trips(target, month=MONTH, download=True)

    assert frame.height == 9
    assert target.exists()
    assert calls == [(extract.TRIP_URL.format(month=MONTH), extract.TIMEOUT_SECONDS)]
    assert [p.name for p in target.parent.iterdir()] == [target.name]  # no .part left


def test_failed_download_publishes_nothing_and_cleans_up(tmp_path, monkeypatch):
    class Broken(io.RawIOBase):
        sent = False

        def readable(self):
            return True

        def readinto(self, buffer):
            if not self.sent:
                self.sent = True
                buffer[:4] = b"PAR1"
                return 4
            raise ConnectionResetError("connection dropped mid-download")

    monkeypatch.setattr(extract, "urlopen", lambda url, timeout=None: Broken())
    target = tmp_path / "yellow_tripdata_2024-01.parquet"
    with pytest.raises(ConnectionResetError):
        extract_trips(target, month=MONTH, download=True)

    assert not target.exists()
    assert list(tmp_path.iterdir()) == []


def write_csv(path: Path, body: str) -> Path:
    path.write_text('"LocationID","Borough","Zone","service_zone"\n' + body, encoding="utf-8")
    return path


def test_zones_become_typed_rows_with_empty_service_zone_as_none(tmp_path):
    path = write_csv(
        tmp_path / "zones.csv",
        '"1","EWR","Newark Airport","EWR"\n'
        '"2","Queens","Jamaica Bay","Boro Zone"\n'
        '"3","Bronx","Allerton/Pelham Gardens",""\n',
    )
    assert extract_zones(path, download=False) == [
        ZoneRow(1, "EWR", "Newark Airport", "EWR"),
        ZoneRow(2, "Queens", "Jamaica Bay", "Boro Zone"),
        ZoneRow(3, "Bronx", "Allerton/Pelham Gardens", None),
    ]


def test_duplicate_location_ids_are_rejected(tmp_path):
    path = write_csv(tmp_path / "zones.csv", '"1","A","x","s"\n"1","B","y","s"\n')
    with pytest.raises(ValueError, match="duplicate"):
        extract_zones(path, download=False)


def test_missing_zone_file_without_download_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        extract_zones(tmp_path / "missing.csv", download=False)
