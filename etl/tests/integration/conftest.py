import psycopg
import pytest


@pytest.fixture
def fixture_db():
    """Guard + clean slate for tests that COMMIT data.

    These tests TRUNCATE the raw tables, so they refuse to run anywhere except
    a database whose name ends in "_fixture" (e.g. nibm_l02_fixture).
    """
    with psycopg.connect(connect_timeout=5) as conn:
        name = conn.execute("SELECT current_database()").fetchone()[0]
    if not name.endswith("_fixture"):
        pytest.skip(
            f"refusing to TRUNCATE tables in '{name}'; run with --env-file ../.env.fixture"
        )
    with psycopg.connect(connect_timeout=5, autocommit=True) as conn:
        conn.execute("TRUNCATE raw.yellow_taxi_trips, raw.taxi_zones RESTART IDENTITY")
    yield name
