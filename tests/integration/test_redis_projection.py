"""Projection Redis sur Redis et PostgreSQL réels, sous un préfixe de clés temporaire.

À exécuter sur un projet Docker isolé.
"""
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from uuid import uuid4

import pytest
from redis.exceptions import ResponseError

from src.common.config import Settings
from src.common.models import Measurement
from src.common.validation import STATION_IDS
from src.storage.postgres import connect, read_projection, upsert_measurement
from src.storage.redis_client import (StaleProjection, apply_projection, connect as connect_redis, keys,
                                      read_indicators)
from src.streaming.indicators import RedisProjector


NOW = datetime(2026, 12, 14, 12, tzinfo=UTC)
T0 = datetime(2026, 12, 13, 10, tzinfo=UTC)


@pytest.fixture
def settings():
    settings = replace(Settings.from_env(), redis_key_prefix=f"meteotest:{uuid4().hex[:12]}")
    yield settings
    with connect_redis(settings) as redis:
        for key in redis.scan_iter(f"{settings.redis_key_prefix}:*"):
            redis.delete(key)


@pytest.fixture
def redis(settings):
    with connect_redis(settings) as client:
        yield client


def station(observed_at=T0, source="archive", temperature=Decimal("5.50"), count=10, station_id="paris"):
    return {"station_id": station_id, "name": station_id.title(), "observed_at": observed_at, "source": source,
            "temperature_c": temperature, "humidity_pct": Decimal("80.00"), "wind_speed_kmh": Decimal("10.0"),
            "measurement_count": count}


def projection(*stations, version=100, total=50, average=Decimal("5.50")):
    return {"stations": list(stations), "total_count": total, "average_latest_temperature_c": average,
            "temperature_station_count": sum(s["temperature_c"] is not None for s in stations), "version": version}


def snapshot(redis, prefix):
    return {key: (redis.type(key), redis.zrange(key, 0, -1, withscores=True) if redis.type(key) == "zset"
                  else redis.hgetall(key)) for key in redis.scan_iter(f"{prefix}:*")}


def independent_sql(db):
    latest = {}
    for station_id in sorted(STATION_IDS):
        latest[station_id] = db.execute(
            "SELECT observed_at, source, temperature_c FROM measurements WHERE station_id = %s "
            "ORDER BY observed_at DESC, source DESC LIMIT 1", (station_id,)).fetchone()
    counts = dict(db.execute("SELECT station_id, count(*) FROM measurements GROUP BY station_id").fetchall())
    temps = [row[2] for row in latest.values() if row and row[2] is not None]
    average = (sum(temps) / len(temps)).quantize(Decimal("0.01"), ROUND_HALF_UP) if temps else None
    return latest, counts, db.execute("SELECT count(*) FROM measurements").fetchone()[0], average


def test_rebuild_matches_independent_sql_without_expiration(settings, redis):
    RedisProjector(settings).rebuild()
    with connect(settings) as db:
        latest, counts, total, average = independent_sql(db)
    data = read_indicators(redis, settings.redis_key_prefix, sorted(STATION_IDS))
    assert int(data["global"]["measurement_count"]) == total
    assert (Decimal(data["global"]["average_latest_temperature_c"]) if average is not None else None) == average
    for station_id in STATION_IDS:
        assert int(data["stats"][station_id]["measurement_count"]) == counts.get(station_id, 0)
        if latest[station_id]:
            observed_at, source, temperature = latest[station_id]
            assert data["latest"][station_id]["observed_at"] == observed_at.isoformat().replace("+00:00", "Z")
            assert data["latest"][station_id]["source"] == source
            assert Decimal(data["latest"][station_id]["temperature_c"]) == temperature
    ranking = [station_id for station_id, _ in data["ranking"]]
    expected = sorted((s for s in STATION_IDS if latest[s] and latest[s][2] is not None),
                      key=lambda s: (latest[s][2], s), reverse=True)
    assert ranking == expected
    assert all(redis.ttl(key) == -1 for key in redis.scan_iter(f"{settings.redis_key_prefix}:*"))


def test_full_rebuild_after_deleting_only_meteoflow_keys(settings, redis):
    projector = RedisProjector(settings)
    projector.rebuild()
    before = snapshot(redis, settings.redis_key_prefix)
    other = f"other:{uuid4()}"
    redis.set(other, "kept")
    try:
        for key in redis.scan_iter(f"{settings.redis_key_prefix}:*"):
            redis.delete(key)
        projector.rebuild()
        after = snapshot(redis, settings.redis_key_prefix)
        assert redis.get(other) == "kept"
    finally:
        redis.delete(other)
        projector.close()
    ignore = {"updated_at", "rebuilt_at", "version"}
    def clean(data):
        return {k: (t, {f: v for f, v in d.items() if f not in ignore} if isinstance(d, dict) else d)
                for k, (t, d) in data.items()}
    assert clean(after) == clean(before)


def test_lua_ordering_rules(settings, redis):
    prefix = settings.redis_key_prefix
    latest = keys(prefix, "paris")["latest"]
    apply_projection(redis, prefix, projection(station(), version=10), mode="rebuild", now=NOW)
    # Mesure plus ancienne reçue après une plus récente : ignorée, compteurs actualisés.
    older = station(observed_at=T0 - timedelta(hours=1), temperature=Decimal("1"), count=11)
    assert apply_projection(redis, prefix, projection(older, version=11, total=51), mode="update", now=NOW) == 0
    assert redis.hget(latest, "temperature_c") == "5.5"
    assert redis.hget(keys(prefix, "paris")["stats"], "measurement_count") == "11"
    assert redis.hget(keys(prefix)["global"], "measurement_count") == "51"
    # À horodatage égal, current l'emporte sur archive, puis archive n'écrase plus current.
    current = station(source="current", temperature=Decimal("7.25"))
    assert apply_projection(redis, prefix, projection(current, version=12), mode="update", now=NOW) == 1
    assert redis.hmget(latest, "source", "source_rank", "temperature_c") == ["current", "2", "7.25"]
    assert apply_projection(redis, prefix, projection(station(), version=13), mode="update", now=NOW) == 0
    assert redis.hget(latest, "source") == "current"
    # Correction de la même clé naturelle : répercutée dans le Hash et le classement.
    corrected = station(source="current", temperature=Decimal("8.00"))
    assert apply_projection(redis, prefix, projection(corrected, version=14), mode="update", now=NOW) == 1
    assert redis.zscore(keys(prefix)["ranking"], "paris") == 8.0
    # Température absente : champ supprimé et ville retirée du classement, jamais remplacée par zéro.
    missing = station(observed_at=T0 + timedelta(hours=1), source="current", temperature=None)
    assert apply_projection(redis, prefix, projection(missing, version=15, average=None), mode="update",
                            now=NOW) == 1
    assert redis.hget(latest, "temperature_c") is None and redis.hget(latest, "humidity_pct") == "80"
    assert redis.zscore(keys(prefix)["ranking"], "paris") is None
    assert redis.hget(keys(prefix)["global"], "average_latest_temperature_c") is None


def test_lua_refuses_stale_or_invalid_projection_without_any_write(settings, redis):
    prefix = settings.redis_key_prefix
    apply_projection(redis, prefix, projection(station(), version=50), mode="rebuild", now=NOW)
    before = snapshot(redis, prefix)
    newer = station(observed_at=T0 + timedelta(hours=2), temperature=Decimal("9"))
    with pytest.raises(StaleProjection):
        apply_projection(redis, prefix, projection(newer, version=49), mode="update", now=NOW)
    broken = station(observed_at=T0 + timedelta(hours=2), temperature="hot")
    with pytest.raises(ResponseError, match="invalid value"):
        apply_projection(redis, prefix, projection(station(station_id="lyon"), broken, version=60),
                         mode="update", now=NOW)
    assert snapshot(redis, prefix) == before


def test_sql_selection_current_priority_and_exact_counts(settings):
    stamp = datetime(1804, 6, 1, tzinfo=UTC)
    with connect(settings) as db:
        try:
            db.execute("SELECT 1")
            db.execute("INSERT INTO stations VALUES ('zz-test', 'Test', 0, 0)")
            rows = [Measurement("zz-test", stamp, 1.0, 50, 5.0, "archive"),
                    Measurement("zz-test", stamp, 2.0, 60, 6.0, "current"),
                    Measurement("zz-test", stamp - timedelta(hours=1), 3.0, 70, 7.0, "current")]
            for _ in range(2):  # relecture : aucune ligne supplémentaire
                for row in rows:
                    upsert_measurement(db, row)
            data = read_projection(db, ["zz-test"])
            only, = data["stations"]
            assert (only["source"], only["temperature_c"], only["measurement_count"]) == ("current", 2, 3)
            assert data["total_count"] == db.execute("SELECT count(*) FROM measurements").fetchone()[0]
        finally:
            db.rollback()


def sql_count(settings, station_id=None):
    with connect(settings) as db:
        if station_id is None:
            return db.execute("SELECT count(*) FROM measurements").fetchone()[0]
        return db.execute("SELECT count(*) FROM measurements WHERE station_id = %s", (station_id,)).fetchone()[0]


def test_restored_or_replaced_postgres_forces_safe_rebuild(settings, redis):
    projector = RedisProjector(settings)
    try:
        projector.rebuild()
        meta = keys(settings.redis_key_prefix)["meta"]
        current_version = int(redis.hget(meta, "version"))
        other = f"other:{uuid4()}"
        redis.set(other, "kept")
        # Restauration : Redis mémorise une position WAL supérieure à celle du PostgreSQL actuel.
        redis.hset(meta, "version", current_version * 1000)
        redis.hset(keys(settings.redis_key_prefix)["global"], "measurement_count", 1)
        projector.refresh("paris")
        assert projector.forced_rebuilds == 1
        assert int(redis.hget(meta, "version")) < current_version * 1000
        assert int(redis.hget(keys(settings.redis_key_prefix)["global"], "measurement_count")) == sql_count(settings)
        # Remplacement : identité de cluster différente, même si la version paraît compatible.
        redis.hset(meta, "pg_identity", "autre-cluster")
        projector.refresh("lyon")
        assert projector.forced_rebuilds == 2
        assert redis.hget(meta, "pg_identity") not in (None, "", "autre-cluster")
        assert redis.get(other) == "kept"
        redis.delete(other)
    finally:
        projector.close()


def test_batch_writes_refresh_redis_without_kafka(settings, redis):
    from src.batch.__main__ import process

    stamps = [datetime(1805, 3, 1, hour, tzinfo=UTC) for hour in range(2)]
    if settings.is_main_project:
        pytest.fail("Test avec écritures persistantes réservé à un projet isolé")
    with connect(settings) as db:
        if db.execute("SELECT 1 FROM measurements WHERE observed_at = ANY(%s) LIMIT 1", (stamps,)).fetchone():
            pytest.fail("Les dates de test sont déjà utilisées")
    projector = RedisProjector(settings)
    broken = RedisProjector(replace(settings, redis_url="redis://redis-unreachable.invalid:6379/0",
                                    redis_max_attempts=2, stream_backoff_seconds=0))
    try:
        projector.rebuild()
        before = sql_count(settings, "lille")

        def fetch(station_id):
            return {t: Measurement(station_id, t, 4.0, 70, 9.0, "archive") for t in stamps}, []

        with connect(settings) as db:
            db.autocommit = True
            assert process(db, ["lille"], stamps, fetch,
                           lambda s: projector.refresh_with_retry(s, sleep=lambda _: None)) == 0
            stats = keys(settings.redis_key_prefix, "lille")["stats"]
            assert int(redis.hget(stats, "measurement_count")) == before + 2 == sql_count(settings, "lille")
            assert int(redis.hget(keys(settings.redis_key_prefix)["global"], "measurement_count")) == sql_count(settings)
            # Redis indisponible : écritures conservées, échec signalé par le code de retour.
            assert process(db, ["geneve"], stamps, fetch,
                           lambda s: broken.refresh_with_retry(s, sleep=lambda _: None)) == 1
    finally:
        projector.close()
        broken.close()
        with connect(settings) as db:
            db.execute("DELETE FROM measurements WHERE observed_at = ANY(%s)", (stamps,))


def test_refresh_recovers_empty_redis(settings, redis):
    projector = RedisProjector(settings)
    try:
        projector.refresh("paris")
        data = read_indicators(redis, settings.redis_key_prefix, STATION_IDS)
        assert all(data["stats"].values())
        assert sum(int(row["measurement_count"]) for row in data["stats"].values()) == sql_count(settings)
    finally:
        projector.close()
