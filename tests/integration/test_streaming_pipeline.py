"""Chaîne réelle Kafka -> consommateur -> PostgreSQL sur des topics et un groupe temporaires.

À exécuter uniquement sur un projet Docker isolé : les mesures de test (année 1803) sont supprimées à la fin.
"""
import json
import threading
from base64 import b64decode
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from time import monotonic
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from src.common.config import Settings
from src.common.models import Measurement
from src.common.validation import STATION_IDS
from src.storage.kafka import Publisher, create_consumer, create_producer
from src.storage.postgres import connect
from src.storage.redis_client import connect as connect_redis, keys
from src.streaming.consumer import PersistentFailure, PostgresWriter, StreamConsumer
from src.streaming.indicators import RedisProjector
from src.streaming.producer import event_message


FIRST = datetime(1803, 1, 1, tzinfo=UTC)
STAMPS = [FIRST, FIRST + timedelta(hours=1)]


@pytest.fixture
def settings():
    suffix = uuid4().hex[:12]
    base = Settings.from_env()
    if base.is_main_project:
        pytest.fail("Test avec écritures persistantes réservé à un projet isolé")
    with connect(base) as db:
        if db.execute("SELECT 1 FROM measurements WHERE observed_at = ANY(%s) LIMIT 1", (STAMPS,)).fetchone():
            pytest.fail("Les dates de test sont déjà utilisées")
    settings = replace(base, kafka_measurements_topic=f"meteo.test.{suffix}",
                       kafka_rejects_topic=f"meteo.test.{suffix}.rejects",
                       kafka_consumer_group=f"meteo-test-{suffix}", stream_backoff_seconds=0,
                       stream_max_attempts=2, redis_max_attempts=2, kafka_delivery_timeout_seconds=10,
                       redis_key_prefix=f"meteotest:{suffix}", redis_timeout_seconds=2)
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    topics = [NewTopic(settings.kafka_measurements_topic, 3, 1), NewTopic(settings.kafka_rejects_topic, 1, 1)]
    for future in admin.create_topics(topics).values():
        future.result(timeout=30)
    try:
        yield settings
    finally:
        for future in admin.delete_topics([t.topic for t in topics]).values():
            future.result(timeout=30)
        with connect(settings) as db:
            db.execute("DELETE FROM measurements WHERE observed_at = ANY(%s)", (STAMPS,))
        with connect_redis(settings) as redis:
            for key in redis.scan_iter(f"{settings.redis_key_prefix}:*"):
                redis.delete(key)


def drive(service, expected, timeout=60):
    service.consumer.subscribe([service.settings.kafka_measurements_topic])
    deadline = monotonic() + timeout
    while service.stats["committed"] < expected and monotonic() < deadline:
        message = service.consumer.poll(1.0)
        if message is not None and not message.error():
            service.handle(message)
    return service.stats


def new_service(settings, projector=None):
    publisher = Publisher(create_producer(settings), settings.kafka_delivery_timeout_seconds + 5)
    service = StreamConsumer(settings, create_consumer(settings), PostgresWriter(settings), publisher,
                             threading.Event(), projector or RedisProjector(settings))
    service.initialize()
    return service


def close(service):
    service.consumer.close()
    service.publisher.close()
    service.writer.close()
    service.projector.close()


def lag(settings):
    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap_servers,
                         "group.id": settings.kafka_consumer_group})
    try:
        partitions = [TopicPartition(settings.kafka_measurements_topic, p) for p in range(3)]
        committed = consumer.committed(partitions, timeout=10)
        return sum(consumer.get_watermark_offsets(tp, timeout=10)[1] - max(tp.offset, 0) for tp in committed)
    finally:
        consumer.close()


def stored(settings):
    with connect(settings) as db:
        return db.execute("SELECT count(*), count(DISTINCT (station_id, observed_at, source)) FROM measurements "
                          "WHERE observed_at = ANY(%s)", (STAMPS,)).fetchone()


def redis_total(settings):
    with connect_redis(settings) as redis:
        return int(redis.hget(keys(settings.redis_key_prefix)["global"], "measurement_count"))


def sql_total(settings):
    with connect(settings) as db:
        return db.execute("SELECT count(*) FROM measurements").fetchone()[0]


def test_end_to_end_at_least_once_with_idempotent_storage(settings):
    measurements = [Measurement(s, t, 5.5, 80, 10.2, "archive") for t in STAMPS for s in sorted(STATION_IDS)]
    publisher = Publisher(create_producer(settings), 15)
    events = [event_message(settings.kafka_measurements_topic, m, "test", datetime.now(UTC)) for m in measurements]
    invalid = [(settings.kafka_measurements_topic, "lyon", json.dumps({"station_id": "lyon", "humidity_pct": 250})),
               (settings.kafka_measurements_topic, b"paris", b"\xff\xfe raw")]
    assert publisher.publish(events + invalid) == 12

    # Interruption après le commit SQL et l'actualisation Redis du premier message, avant son commit Kafka.
    crashing = new_service(settings)
    crashing.commit = lambda message: (_ for _ in ()).throw(RuntimeError("arrêt simulé"))
    with pytest.raises(RuntimeError, match="arrêt simulé"):
        drive(crashing, 1)
    close(crashing)
    assert stored(settings) == (1, 1) and lag(settings) == 12
    assert redis_total(settings) == sql_total(settings)

    service = new_service(settings)
    stats = drive(service, 12)
    close(service)
    assert (stats["inserted"], stats["unchanged"], stats["rejected"], stats["committed"]) == (9, 1, 2, 12)
    assert stored(settings) == (10, 10) and lag(settings) == 0
    assert redis_total(settings) == sql_total(settings)

    # Relecture complète : aucune nouvelle ligne.
    assert publisher.publish(events) == 10
    service = new_service(settings)
    assert drive(service, 10)["unchanged"] == 10
    close(service)
    assert stored(settings) == (10, 10) and lag(settings) == 0
    assert redis_total(settings) == sql_total(settings)
    publisher.close()

    reader = Consumer({"bootstrap.servers": settings.kafka_bootstrap_servers, "group.id": f"r-{uuid4()}",
                       "auto.offset.reset": "earliest"})
    reader.subscribe([settings.kafka_rejects_topic])
    rejects, deadline = [], monotonic() + 30
    while len(rejects) < 2 and monotonic() < deadline:
        message = reader.poll(1.0)
        if message is not None and not message.error():
            rejects.append((message.key().decode(), json.loads(message.value())))
    reader.close()
    by_reason = {value["reason"]: (key, value) for key, value in rejects}
    key, value = by_reason["invalid_utf8"]
    assert key == value["reject_id"] == f"{value['topic']}:{value['partition']}:{value['offset']}"
    assert b64decode(value["payload"]) == b"\xff\xfe raw" and value["key"] == "paris"
    assert by_reason["missing_field:observed_at"][1]["payload"] == invalid[0][2]


def test_postgres_outage_stops_without_commit(settings):
    publisher = Publisher(create_producer(settings), 15)
    m = Measurement("paris", FIRST, 5.5, 80, 10.2, "archive")
    publisher.publish([event_message(settings.kafka_measurements_topic, m, "test", datetime.now(UTC))])
    publisher.close()
    service = new_service(settings)
    service.writer = PostgresWriter(replace(settings, postgres_host="postgres-unreachable.invalid"))
    with pytest.raises(PersistentFailure, match="écriture PostgreSQL"):
        drive(service, 1)
    close(service)
    assert lag(settings) == 1 and stored(settings) == (0, 0)
    service = new_service(settings)
    assert drive(service, 1)["inserted"] == 1
    close(service)
    assert lag(settings) == 0 and stored(settings) == (1, 1)


def test_redis_outage_after_sql_commit_blocks_offset(settings):
    publisher = Publisher(create_producer(settings), 15)
    m = Measurement("lille", FIRST, 5.5, 80, 10.2, "archive")
    publisher.publish([event_message(settings.kafka_measurements_topic, m, "test", datetime.now(UTC))])
    publisher.close()
    service = new_service(settings)
    service.projector.close()
    service.projector = RedisProjector(replace(settings, redis_url="redis://redis-unreachable.invalid:6379/0"))
    with pytest.raises(PersistentFailure, match="actualisation Redis"):
        drive(service, 1)
    close(service)
    assert stored(settings) == (1, 1) and lag(settings) == 1
    assert redis_total(settings) == sql_total(settings) - 1
    service = new_service(settings)
    assert drive(service, 1)["unchanged"] == 1
    close(service)
    assert lag(settings) == 0 and redis_total(settings) == sql_total(settings)
