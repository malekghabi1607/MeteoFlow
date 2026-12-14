import json
import shutil
import signal
import threading
from base64 import b64decode
from contextlib import nullcontext
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from io import StringIO
from pathlib import Path
from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaException

from src.common.config import Settings
from src.common.models import Measurement, MeasurementEvent
from src.common.open_meteo import VARIABLES, OpenMeteoClient
from src.common.validation import InvalidMeasurement, STATION_IDS, parse_event
from src.storage.kafka import DeliveryError, Publisher
from src.streaming.common import install_stop_handlers
from src.streaming.consumer import Interrupted, PersistentFailure, StreamConsumer, TransientError
from src.streaming.indicators import ProjectionError
from src.streaming.producer import (ReplayError, event_message, live_cycle, load_replay, main as producer_main,
                                    run_replay, run_sequence, synthetic_anomalies, synthetic_groups)


REPLAY = Path("data/replay")
STAMP = datetime(2026, 12, 12, 5, tzinfo=UTC)


@pytest.fixture
def settings(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "fictitious-test-value")
    return replace(Settings.from_env(), stream_backoff_seconds=0, stream_max_attempts=3,
                   http_backoff_seconds=0)


class FakeProducer:
    def __init__(self, error=None, hang=False):
        self.error, self.hang, self.pending, self.sent = error, hang, [], []

    def produce(self, topic, key, value, on_delivery):
        self.pending.append((on_delivery, (topic, key, value)))

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        if self.hang:
            return len(self.pending)
        for index, (callback, message) in enumerate(self.pending):
            failed = self.error is not None and index == len(self.pending) - 1
            callback(self.error if failed else None, None)
            if not failed:
                self.sent.append(message)
        self.pending = []
        return 0


class FakeMessage:
    def __init__(self, value, key=b"paris", offset=7, partition=1, topic="meteo.measurements"):
        self._value, self._key, self._offset, self._partition, self._topic = value, key, offset, partition, topic

    def value(self): return self._value
    def key(self): return self._key
    def offset(self): return self._offset
    def partition(self): return self._partition
    def topic(self): return self._topic
    def error(self): return None


class FakeConsumer:
    def __init__(self, log, messages=(), fail_commits=0):
        self.log, self.messages, self.fail_commits, self.polls = log, list(messages), fail_commits, 0

    def subscribe(self, topics): pass

    def poll(self, timeout):
        self.polls += 1
        return self.messages.pop(0) if self.messages else None

    def commit(self, offsets, asynchronous):
        assert asynchronous is False
        if self.fail_commits:
            self.fail_commits -= 1
            raise KafkaException("commit refusé")
        self.log.append(("commit", offsets[0].partition, offsets[0].offset))
        return offsets


class FakeWriter:
    def __init__(self, log, failures=0):
        self.log, self.failures = log, failures

    def write(self, measurement):
        if self.failures:
            self.failures -= 1
            self.log.append(("write-failed",))
            raise TransientError("OperationalError")
        self.log.append(("write", measurement.station_id))
        return "inserted"


class FakeProjector:
    def __init__(self, log, failures=0):
        self.log, self.failures = log, failures

    def rebuild(self):
        if self.failures:
            self.failures -= 1
            self.log.append(("rebuild-failed",))
            raise ProjectionError("Redis : ConnectionError")
        self.log.append(("rebuild",))
        return {"stations": [], "total_count": 0, "temperature_station_count": 0,
                "average_latest_temperature_c": None, "version": 1}

    def refresh(self, station_id):
        if self.failures:
            self.failures -= 1
            self.log.append(("redis-failed",))
            raise ProjectionError("Redis : ConnectionError")
        self.log.append(("redis", station_id))
        return 1


class RecordingPublisher:
    def __init__(self, log, fail=False):
        self.log, self.fail, self.messages = log, fail, []

    def publish(self, messages):
        messages = list(messages)
        if self.fail:
            self.log.append(("reject-failed",))
            raise DeliveryError("0/1 publications confirmées")
        self.messages.extend(messages)
        self.log.append(("reject", messages[0][1]))
        return len(messages)


def valid_event(station="paris", mode="replay"):
    measurement = Measurement(station, STAMP, 3.3, 97, 6.5, "archive")
    return MeasurementEvent(measurement, mode, STAMP + timedelta(days=2)).to_json().encode()


def make_consumer(settings, log, messages=(), *, writer_failures=0, publisher_fails=False, commit_failures=0,
                  redis_failures=0):
    consumer = FakeConsumer(log, messages, commit_failures)
    publisher = RecordingPublisher(log, publisher_fails)
    service = StreamConsumer(settings, consumer, FakeWriter(log, writer_failures), publisher,
                             threading.Event(), FakeProjector(log, redis_failures), now=lambda: STAMP)
    return service, consumer, publisher


# ------------------------------------------------------------- sérialisation
def test_event_keeps_key_source_and_timestamps(settings):
    measurement = Measurement("lyon", STAMP, 6.4, 96, 15.3, "archive")
    topic, key, value = event_message(settings.kafka_measurements_topic, measurement, "replay", STAMP)
    assert (topic, key) == ("meteo.measurements", "lyon")
    payload = json.loads(value)
    assert payload["observed_at"] == "2026-12-12T05:00:00Z"
    assert (payload["source"], payload["mode"], payload["schema_version"]) == ("archive", "replay", 1)
    assert parse_event(value.encode(), key=key).measurement == measurement


@pytest.mark.parametrize(("data", "reason"), [
    (None, "missing_value"),
    (b"\xff\xfe{", "invalid_utf8"),
    (b"{not json", "invalid_json"),
    (json.dumps(json.loads(valid_event()) | {"temperature_f": 38}).encode(), "unexpected_field"),
    (json.dumps(json.loads(valid_event()) | {"observed_at": "2026-12-12T05:00:00"}).encode(), "invalid_timestamp"),
])
def test_invalid_kafka_payloads(data, reason):
    with pytest.raises(InvalidMeasurement, match=reason):
        parse_event(data, key="paris")


# --------------------------------------------------------------------- rejeu
def test_replay_dataset_is_chronological_and_complete():
    groups = load_replay(REPLAY)
    assert len(groups) == 48 and sum(map(len, groups)) == 240
    stamps = [group[0].observed_at for group in groups]
    assert stamps[0] == datetime(2026, 12, 12, tzinfo=UTC) and stamps[-1] == datetime(2026, 12, 13, 23, tzinfo=UTC)
    assert all(later - earlier == timedelta(hours=1) for earlier, later in zip(stamps, stamps[1:]))
    assert all({m.station_id for m in group} == STATION_IDS and {m.source for m in group} == {"archive"}
               for group in groups)


def test_replay_refuses_altered_or_interpolated_data(tmp_path):
    directory = tmp_path / "replay"
    shutil.copytree(REPLAY, directory)
    path = directory / "measurements.jsonl"
    lines = path.read_text(encoding="utf-8").splitlines()
    lines[0] = lines[0].replace('"temperature_c": 3.3', '"temperature_c": 3.4')
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    with pytest.raises(ReplayError, match="SHA-256"):
        load_replay(directory)
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    manifest["sha256"]["measurements.jsonl"] = sha256(path.read_bytes()).hexdigest()
    (directory / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ReplayError, match="réponses originales"):
        load_replay(directory)


class FakeClock:
    def __init__(self, stop_after=None):
        self.time, self.stop_after, self.waits = 0.0, stop_after, []

    def __call__(self):
        return self.time

    def is_set(self):
        return self.stop_after is not None and len(self.waits) >= self.stop_after

    def wait(self, delay):
        self.waits.append(delay)
        self.time += delay
        return self.is_set()


def test_replay_publishes_one_confirmed_group_every_two_seconds(settings):
    clock = FakeClock()
    producer = FakeProducer()
    sent_at = []
    publisher = Publisher(producer, 1)
    original = publisher.publish
    publisher.publish = lambda messages: sent_at.append(clock.time) or original(messages)
    assert run_replay(settings, publisher, load_replay(REPLAY), clock, clock=clock, now=lambda: STAMP) == 240
    assert sent_at == [2.0 * index for index in range(48)]
    events = [(key, json.loads(value)) for _, key, value in producer.sent]
    assert all(key == payload["station_id"] and payload["mode"] == "replay" for key, payload in events)
    for station in STATION_IDS:
        stamps = [payload["observed_at"] for key, payload in events if key == station]
        assert len(stamps) == 48 and stamps == sorted(stamps)


def test_replay_stops_on_signal_without_counting_unconfirmed(settings):
    clock = FakeClock(stop_after=3)
    publisher = Publisher(FakeProducer(), 1)
    assert run_replay(settings, publisher, load_replay(REPLAY), clock, clock=clock) == 15
    with pytest.raises(DeliveryError, match="4/5"):
        run_replay(settings, Publisher(FakeProducer(error="timeout"), 1), load_replay(REPLAY), FakeClock())
    with pytest.raises(DeliveryError, match="0/5"):
        run_replay(settings, Publisher(FakeProducer(hang=True), 1), load_replay(REPLAY), FakeClock())


# ---------------------------------------------------------------------- live
def current_response(time, humidity=81):
    mock = Mock(status_code=200, headers={})
    mock.json.return_value = {
        "utc_offset_seconds": 0, "current_units": {"time": "iso8601", "interval": "seconds", **VARIABLES},
        "current": {"time": time, "interval": 900, "temperature_2m": 6.8,
                    "relative_humidity_2m": humidity, "wind_speed_10m": 12.3},
    }
    return nullcontext(mock)


def test_live_cycle_with_simulated_http(settings):
    stations = [{"station_id": s, "latitude": 45.0, "longitude": 5.0}
                for s in ("annecy", "geneve", "lille", "lyon", "paris")]
    session = Mock()
    session.get.side_effect = [
        current_response("2026-12-14T09:15"), nullcontext(Mock(status_code=400, headers={})),
        current_response("2026-12-14T09:15"), current_response("2026-12-14T09:15", humidity=250),
        current_response("2026-12-14T09:15"),
    ]
    producer = FakeProducer()
    raw = StringIO()
    counts = live_cycle(settings, OpenMeteoClient(settings, session, Mock()), stations,
                        Publisher(producer, 1), raw, now=lambda: datetime(2026, 12, 14, 9, 16, tzinfo=UTC))
    assert counts == {"collected": 3, "failed": 1, "rejected": 1, "confirmed": 4}
    assert len(raw.getvalue().splitlines()) == 4
    events = [(key, json.loads(value)) for topic, key, value in producer.sent if topic == "meteo.measurements"]
    assert [key for key, _ in events] == ["annecy", "lille", "paris"]
    assert all(p["observed_at"] == "2026-12-14T09:15:00Z" and (p["source"], p["mode"]) == ("current", "live")
               and p["produced_at"] == "2026-12-14T09:16:00Z" for _, p in events)
    (topic, key, value), = [m for m in producer.sent if m[0] == "meteo.rejects"]
    reject = json.loads(value)
    assert (reject["stage"], reject["reason"], reject["key"]) == ("producer", "out_of_range:humidity_pct", "lyon")
    assert reject["payload"]["current"]["relative_humidity_2m"] == 250


# ---------------------------------------------------------------- consommateur
def test_offset_committed_only_after_sql_transaction(settings):
    log = []
    service, _, _ = make_consumer(settings, log)
    assert service.handle(FakeMessage(valid_event(), offset=41)) == "inserted"
    assert log == [("write", "paris"), ("redis", "paris"), ("commit", 1, 42)]


def test_transient_sql_failure_is_retried_before_commit(settings):
    log = []
    service, _, _ = make_consumer(settings, log, writer_failures=2)
    service.handle(FakeMessage(valid_event()))
    assert log == [("write-failed",), ("write-failed",), ("write", "paris"), ("redis", "paris"), ("commit", 1, 8)]


def test_persistent_sql_failure_stops_without_commit_or_next_message(settings):
    log = []
    messages = [FakeMessage(valid_event(), offset=1), FakeMessage(valid_event(), offset=2)]
    service, consumer, _ = make_consumer(settings, log, messages, writer_failures=99)
    with pytest.raises(PersistentFailure, match="écriture PostgreSQL"):
        service.run()
    assert log == [("rebuild",)] + [("write-failed",)] * 3 and consumer.polls == 1


def test_restart_rereads_uncommitted_message(settings):
    """Interruption entre le commit SQL et le commit Kafka : le message est relu au redémarrage."""
    log = []
    message = FakeMessage(valid_event(), offset=5)
    service, _, _ = make_consumer(settings, log, commit_failures=99)
    with pytest.raises(PersistentFailure, match="commit Kafka"):
        service.handle(message)
    assert log == [("write", "paris"), ("redis", "paris")]
    restarted, _, _ = make_consumer(settings, log)
    restarted.handle(message)
    assert log == [("write", "paris"), ("redis", "paris")] * 2 + [("commit", 1, 6)]


def test_invalid_message_rejected_and_confirmed_before_commit(settings):
    log = []
    service, _, publisher = make_consumer(settings, log)
    raw = b"\xff\x00 not utf-8"
    assert service.handle(FakeMessage(raw, key=b"lyon", offset=418)) == "rejected"
    assert log == [("reject", "meteo.measurements:1:418"), ("commit", 1, 419)]
    (topic, key, value), = publisher.messages
    reject = json.loads(value)
    assert topic == "meteo.rejects" and key == reject["reject_id"] == "meteo.measurements:1:418"
    assert (reject["stage"], reject["reason"], reject["key"], reject["partition"], reject["offset"]) == (
        "consumer", "invalid_utf8", "lyon", 1, 418)
    assert reject["payload_encoding"] == "base64" and b64decode(reject["payload"]) == raw
    assert reject["rejected_at"] == "2026-12-12T05:00:00Z"


def test_key_mismatch_keeps_original_text(settings):
    log = []
    service, _, publisher = make_consumer(settings, log)
    service.handle(FakeMessage(valid_event("paris"), key=b"lille"))
    reject = json.loads(publisher.messages[0][2])
    assert reject["reason"] == "station_key_mismatch" and reject["payload_encoding"] == "utf-8"
    assert reject["payload"].encode() == valid_event("paris")


def test_failed_reject_publication_blocks_commit(settings):
    log = []
    service, _, _ = make_consumer(settings, log, publisher_fails=True)
    with pytest.raises(PersistentFailure, match="publication du rejet"):
        service.handle(FakeMessage(b"{}"))
    assert log == [("reject-failed",)] * 3


def test_stop_signal_ends_loop_and_retries(settings):
    stop = threading.Event()
    previous = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}
    try:
        install_stop_handlers(stop)
        signal.raise_signal(signal.SIGTERM)
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
    assert stop.is_set()
    log = []
    service, consumer, _ = make_consumer(settings, log, [FakeMessage(valid_event())], writer_failures=99)
    service.stop = stop
    service.run()
    assert consumer.polls == 0 and log == [("rebuild",)]
    service.settings = replace(settings, stream_backoff_seconds=1)
    with pytest.raises(Interrupted):
        service.handle(FakeMessage(valid_event()))
    assert log == [("rebuild",), ("write-failed",)]


# ------------------------------------------------------------------- Redis
def test_redis_failure_after_sql_blocks_commit(settings):
    log = []
    service, _, _ = make_consumer(settings, log, redis_failures=99)
    with pytest.raises(PersistentFailure, match="actualisation Redis"):
        service.handle(FakeMessage(valid_event()))
    assert log == [("write", "paris")] + [("redis-failed",)] * 5


def test_redis_recovers_then_commit(settings):
    log = []
    service, _, _ = make_consumer(settings, log, redis_failures=2)
    service.handle(FakeMessage(valid_event(), offset=9))
    assert log == [("write", "paris"), ("redis-failed",), ("redis-failed",), ("redis", "paris"), ("commit", 1, 10)]


def test_redis_initialized_before_kafka_and_failure_stops(settings):
    log = []
    service, consumer, _ = make_consumer(settings, log, [FakeMessage(valid_event())], redis_failures=99)
    with pytest.raises(PersistentFailure, match="initialisation Redis"):
        service.run()
    assert log == [("rebuild-failed",)] * 5 and consumer.polls == 0


# ---------------------------------------------------------------- mode test
def test_test_messages_refused_on_main_project(settings):
    log = []
    main, _, publisher = make_consumer(replace(settings, project_name="meteoflow"), log)
    assert main.handle(FakeMessage(valid_event(mode="test"))) == "rejected"
    assert json.loads(publisher.messages[0][2])["reason"] == "test_mode_forbidden"
    assert ("write", "paris") not in log
    isolated, _, _ = make_consumer(replace(settings, project_name="meteoflow-s07"), log)
    assert isolated.handle(FakeMessage(valid_event(mode="test"))) == "inserted"


def test_producer_refuses_test_mode_on_main_project(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "fictitious-test-value")
    monkeypatch.setenv("APP_MODE", "test")
    monkeypatch.setenv("METEOFLOW_PROJECT", "meteoflow")
    with pytest.raises(SystemExit) as error:
        producer_main([])
    assert error.value.code == 2


def test_synthetic_data_is_isolated_and_anomalies_are_invalid():
    groups = synthetic_groups()
    assert groups == synthetic_groups() and len(groups) == 24 and sum(map(len, groups)) == 120
    assert all(m.observed_at.year == 2000 and m.source == "current" for g in groups for m in g)
    reasons = []
    for _, key, value in synthetic_anomalies("t", STAMP):
        with pytest.raises(InvalidMeasurement) as error:
            parse_event(value if isinstance(value, bytes) else value.encode(),
                        key=key.decode() if isinstance(key, bytes) else key)
        reasons.append(str(error.value).split(":")[0])
    assert reasons == ["out_of_range", "station_key_mismatch", "unknown_station", "invalid_json", "invalid_utf8"]


@pytest.mark.parametrize(("stopped", "expected"), [(False, "completed"), (True, "interrupted")])
def test_sequence_status_distinguishes_completion_and_interruption(settings, tmp_path, stopped, expected):
    settings = replace(settings, app_mode="test", raw_data_dir=tmp_path, replay_interval_seconds=0)
    producer = FakeProducer()
    stop = threading.Event()
    if stopped:
        stop.set()
    assert run_sequence(settings, Publisher(producer, 1), stop) == 0
    status = json.loads((tmp_path / "producer-test-status.json").read_text(encoding="utf-8"))
    assert status["status"] == expected and status["expected"] == 120
    assert status["published"] == (0 if stopped else 120)
    assert len(producer.sent) == (0 if stopped else 125)


@pytest.mark.parametrize("raw", [b"[" * 20000 + b"]" * 20000, br'{"\ud800":1}'])
def test_consumer_handles_unusual_json(settings, raw):
    log = []
    service, _, publisher = make_consumer(settings, log)
    assert service.handle(FakeMessage(raw)) == "rejected"
    record = json.loads(publisher.messages[0][2].encode("utf-8"))
    assert record["payload"].encode() == raw
    assert service.handle(FakeMessage(valid_event(), offset=8)) == "inserted"


def test_full_queue_has_deadline():
    producer = Mock()
    producer.produce.side_effect = [BufferError(), AssertionError("deadline exceeded")]
    producer.flush.return_value = 0
    with pytest.raises(DeliveryError):
        Publisher(producer, 0).publish([("topic", "key", "value")])
