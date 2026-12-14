"""Couches de lecture du tableau de bord sur PostgreSQL et Redis réels (lecture seule, préfixe temporaire).

À exécuter sur un projet Docker isolé.
"""
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from src.common.config import Settings
from src.dashboard import data_postgres, data_redis
from src.storage.postgres import connect, read_projection
from src.storage.redis_client import apply_projection, connect as connect_redis


@pytest.fixture
def settings():
    settings = replace(Settings.from_env(), redis_key_prefix=f"meteotest:{uuid4().hex[:12]}")
    yield settings
    with connect_redis(settings) as redis:
        for key in redis.scan_iter(f"{settings.redis_key_prefix}:*"):
            redis.delete(key)


@pytest.fixture
def db(settings):
    with connect(settings) as connection:
        connection.read_only = True
        yield connection


def test_history_and_comparison_match_independent_sql(db):
    bounds = data_postgres.date_bounds(db)
    assert bounds is not None
    day = bounds[0]
    stations = list(data_redis.STATIONS)
    frame = data_postgres.fetch_history(db, stations, day, day, None)
    expected = db.execute("SELECT count(*) FROM measurements WHERE observed_at::date = %s", (day,)).fetchone()[0]
    assert len(frame) == expected > 0
    assert not frame.duplicated(["observed_at", "station_id", "source"]).any()
    assert frame["observed_at"].dt.date.eq(day).all()  # journée de fin incluse, rien au-delà

    compared = data_postgres.compare_stations(db, stations, bounds[0], bounds[1], "archive", "temperature_c")
    for row in compared.itertuples():
        count, minimum, average = db.execute(
            "SELECT count(*), min(temperature_c), round(avg(temperature_c), 2) FROM measurements "
            "WHERE station_id = %s AND source = 'archive'", (row.station_id,)).fetchone()
        assert row.Mesures == count
        assert row.Minimum == (None if minimum is None else float(minimum))
        assert row.Moyenne == (None if average is None else float(average))

    later = bounds[1] + timedelta(days=30)
    assert data_postgres.fetch_history(db, stations, later, later, None).empty
    assert data_postgres.compare_stations(
        db, ["paris"], later, later, None, "humidity_pct")["Mesures"].tolist() == [0]


def test_read_current_matches_projection(settings, db):
    projection = read_projection(db)
    with connect_redis(settings) as redis:
        apply_projection(redis, settings.redis_key_prefix, projection, mode="rebuild",
                         now=datetime.now(UTC))
        current = data_redis.read_current(redis, settings.redis_key_prefix)
    assert current["total_count"] == projection["total_count"]
    assert current["stations_with_measurements"] == len(projection["stations"])
    by_station = {s["station_id"]: s for s in current["stations"]}
    for station in projection["stations"]:
        shown = by_station[station["station_id"]]
        assert shown["observed_at"] == station["observed_at"]
        assert shown["measurement_count"] == station["measurement_count"]
        assert shown["temperature_c"] == (None if station["temperature_c"] is None else float(station["temperature_c"]))
