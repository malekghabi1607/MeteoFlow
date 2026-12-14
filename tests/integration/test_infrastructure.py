from uuid import uuid4

import psycopg
import pytest

from src.common.config import Settings
from src.common.validation import STATION_IDS
from src.storage.kafka import check_topics
from src.storage.postgres import connect, read_stations
from src.storage.redis_client import connect as connect_redis


@pytest.fixture
def settings():
    return Settings.from_env()


def test_postgres_schema_and_constraints(settings):
    assert {row["station_id"] for row in read_stations(settings)} == STATION_IDS
    with connect(settings) as connection:
        assert connection.execute("SHOW server_encoding").fetchone() == ("UTF8",)
        assert connection.execute("SHOW TimeZone").fetchone() == ("UTC",)
        tables = connection.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        assert {row[0] for row in tables} == {"stations", "measurements", "rejects"}
        insert = ("INSERT INTO measurements (station_id, observed_at, source, humidity_pct) "
                  "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING")
        for value in (101, float("nan"), None):
            with pytest.raises(psycopg.errors.CheckViolation), connection.transaction():
                connection.execute(insert, ("paris", "1800-01-01T00:00:00Z", "archive", value))
        params = ("paris", "1800-01-01T00:00:00Z", "archive", 50)
        assert connection.execute(insert, params).rowcount == 1
        assert connection.execute(insert, params).rowcount == 0
        connection.rollback()


def test_kafka_topics(settings):
    check_topics(settings)


def test_redis_isolated_structures(settings):
    prefix = f"meteoflow:test:{uuid4()}"
    latest, ranking = f"{prefix}:latest", f"{prefix}:ranking"
    with connect_redis(settings) as redis:
        assert redis.ping()
        try:
            redis.hset(latest, mapping={"temperature_c": 12})
            redis.zadd(ranking, {"paris": 12})
            assert redis.hget(latest, "temperature_c") == "12"
            assert redis.zscore(ranking, "paris") == 12
        finally:
            redis.delete(latest, ranking)
