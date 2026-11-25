# Lab 01 write-up: taxi ingestion pipeline

## First-run counts

| Check | Expected | Mine |
| --- | --- | --- |
| Zones loaded (`--zones-only`) | 265 | 265 |
| Source rows read | 2,964,624 | 2,964,624 |
| Accepted rows | 2,964,568 | 2,964,568 |
| Inserted rows (CLI) | 2,964,568 | 2,964,568 |
| `SELECT count(*) FROM raw.yellow_taxi_trips` | 2,964,568 | 2,964,568 |
| Invalid timestamps / negative distance in table | 0 | 0 |
| `SELECT sum(fare_amount) FROM raw.yellow_taxi_trips` | 53,880,405.30 | 53,880,405.30 |

## Why a legitimate negative fare survives

A negative fare_amount is not a broken row. It is how the meter records a
refund, a dispute or an adjustment, so it is real money information that later
reports need. My cleaning rules only reject rows that cannot be trusted as
trips: missing or unusable timestamps, drop-off before pickup, and negative
distance. A negative fare says nothing about whether the trip itself is
well-formed, so clean_trips leaves it alone, and the table has no constraint
forbidding it. Dropping these rows would silently change the fare total, so
the load keeps them and the fare sum matches the official figure.

## Why a raw trip rerun appends

raw.yellow_taxi_trips uses a generated surrogate key (trip_id), and TLC data
has no reliable natural trip ID. Similar-looking records can be different
trips. Because the database cannot tell that a row from run 2 is the same as a
row from run 1, every run's rows get fresh trip_id values and are simply
appended. On the fixture database, loading the same 5 accepted rows twice took
the count from 5 to 10. The zone table is different: it has a real primary key
(location_id), so INSERT ... ON CONFLICT makes repeating it safe.

## Commit

Commit hash: (paste the output of git rev-parse HEAD)