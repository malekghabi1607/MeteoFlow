"""Consommateur Kafka : validation, écriture PostgreSQL idempotente, rejets confirmés, commit manuel."""
import logging
import threading
from collections import Counter
from datetime import UTC, datetime

import psycopg
from confluent_kafka import KafkaError, KafkaException, TopicPartition

from src.common.config import Settings
from src.common.logging_config import configure_logging
from src.common.models import utc_iso
from src.common.validation import InvalidMeasurement, parse_event
from src.storage.kafka import DeliveryError, Publisher, create_consumer, create_producer
from src.storage.postgres import connect, upsert_measurement
from src.streaming.common import install_stop_handlers, raw_content, reject_record
from src.streaming.indicators import ProjectionError, RedisProjector, summary


LOGGER = logging.getLogger("src.streaming.consumer")


class TransientError(RuntimeError):
    """Échec susceptible de disparaître : la même opération est retentée."""


class PersistentFailure(RuntimeError):
    """Réessais épuisés : arrêt sans valider l'offset en cours."""


class Interrupted(RuntimeError):
    """Arrêt demandé pendant les réessais : l'offset en cours n'est pas validé."""


class PostgresWriter:
    """Une connexion réutilisée ; elle est recréée après une erreur de connexion."""

    def __init__(self, settings: Settings, connector=connect):
        self.settings = settings
        self.connector = connector
        self.connection = None

    def write(self, measurement) -> str:
        try:
            if self.connection is None or self.connection.closed:
                self.connection = self.connector(self.settings)
                self.connection.autocommit = True
            return upsert_measurement(self.connection, measurement)
        except (psycopg.DataError, psycopg.IntegrityError) as error:
            raise InvalidMeasurement(f"database_rejected:{error.sqlstate}") from None
        except psycopg.Error as error:
            self.close()
            raise TransientError(type(error).__name__) from None

    def close(self) -> None:
        if self.connection is not None:
            try:
                self.connection.close()
            except psycopg.Error:
                pass
            self.connection = None


class StreamConsumer:
    def __init__(self, settings: Settings, consumer, writer, publisher: Publisher, stop, projector, *, now=None):
        self.settings = settings
        self.consumer = consumer
        self.writer = writer
        self.projector = projector
        self.publisher = publisher
        self.stop = stop
        self.now = now or (lambda: datetime.now(UTC))
        self.stats = Counter()

    def initialize(self) -> None:
        """Reconstruit Redis depuis PostgreSQL avant toute lecture Kafka."""
        projection = self.retry("initialisation Redis", self.projector.rebuild, (ProjectionError,),
                                attempts=self.settings.redis_max_attempts)
        LOGGER.info("Redis initialisé depuis PostgreSQL : %s", summary(projection))

    def run(self) -> None:
        self.initialize()
        self.consumer.subscribe([self.settings.kafka_measurements_topic])
        LOGGER.info("Abonné à %s, groupe %s", self.settings.kafka_measurements_topic,
                    self.settings.kafka_consumer_group)
        idle = True
        while not self.stop.is_set():
            message = self.consumer.poll(1.0)
            if message is None:
                if not idle:
                    LOGGER.info("En attente de messages ; bilan : %s", dict(self.stats))
                idle = True
                continue
            if message.error():
                error = message.error()
                if error.fatal():
                    raise KafkaException(error)
                if error.code() != KafkaError._PARTITION_EOF:
                    LOGGER.warning("Kafka : %s", error)
                continue
            idle = False
            self.handle(message)

    def handle(self, message) -> str:
        """Traite un message puis valide son offset ; lève une exception si l'offset ne peut être validé."""
        position = f"{message.topic()}[{message.partition()}]@{message.offset()}"
        try:
            event = self.decode(message)
            if event.mode == "test" and self.settings.is_main_project:
                raise InvalidMeasurement("test_mode_forbidden")
            outcome = self.retry("écriture PostgreSQL", lambda: self.writer.write(event.measurement),
                                 (TransientError,))
            self.retry("actualisation Redis", lambda: self.projector.refresh(event.measurement.station_id),
                       (ProjectionError,), attempts=self.settings.redis_max_attempts)
        except InvalidMeasurement as error:
            outcome = "rejected"
            self.reject(message, str(error))
            LOGGER.warning("%s rejeté (%s), rejet confirmé dans %s", position, error,
                           self.settings.kafka_rejects_topic)
        else:
            m = event.measurement
            LOGGER.info("%s %s %s %s/%s : %s", position, m.station_id, utc_iso(m.observed_at), m.source,
                        event.mode, outcome)
        self.retry("commit Kafka", lambda: self.commit(message), (KafkaException,))
        self.stats[outcome] += 1
        self.stats["committed"] += 1
        return outcome

    @staticmethod
    def decode(message):
        key = message.key()
        if key is None:
            raise InvalidMeasurement("missing_key")
        try:
            key = key.decode("utf-8")
        except UnicodeDecodeError:
            raise InvalidMeasurement("invalid_key") from None
        return parse_event(message.value(), key=key)

    def reject(self, message, reason: str) -> None:
        reject_id = f"{message.topic()}:{message.partition()}:{message.offset()}"
        encoding, payload = raw_content(message.value())
        record = reject_record(
            stage="consumer", reason=reason, rejected_at=self.now(), reject_id=reject_id,
            key=message.key(), payload=payload, payload_encoding=encoding,
            topic=message.topic(), partition=message.partition(), offset=message.offset(),
        )
        self.retry("publication du rejet",
                   lambda: self.publisher.publish([(self.settings.kafka_rejects_topic, reject_id, record)]),
                   (DeliveryError,))

    def commit(self, message) -> None:
        partitions = self.consumer.commit(
            offsets=[TopicPartition(message.topic(), message.partition(), message.offset() + 1)],
            asynchronous=False,
        )
        failed = [partition for partition in partitions or [] if partition.error]
        if failed:
            raise KafkaException(failed[0].error)

    def retry(self, label: str, action, errors, *, attempts=None):
        attempts = attempts or self.settings.stream_max_attempts
        for attempt in range(1, attempts + 1):
            try:
                return action()
            except errors as error:
                if attempt == attempts:
                    raise PersistentFailure(f"{label} : {attempt} tentatives échouées ({error})") from None
                delay = min(self.settings.stream_max_backoff_seconds,
                            self.settings.stream_backoff_seconds * 2 ** (attempt - 1))
                LOGGER.warning("%s : tentative %d/%d échouée (%s), nouvel essai dans %.1f s",
                               label, attempt, attempts, error, delay)
                if self.stop.wait(delay):
                    raise Interrupted(label) from None


def main() -> int:
    settings = Settings.from_env()
    configure_logging(settings.log_level)
    stop = threading.Event()
    install_stop_handlers(stop)
    consumer = create_consumer(settings)
    publisher = Publisher(create_producer(settings, "meteoflow-consumer-rejects"),
                          settings.kafka_delivery_timeout_seconds + 5)
    writer = PostgresWriter(settings)
    projector = RedisProjector(settings)
    service = StreamConsumer(settings, consumer, writer, publisher, stop, projector)
    code = 0
    try:
        service.run()
    except Interrupted as error:
        LOGGER.warning("Arrêt demandé pendant : %s ; offset en cours non validé", error)
    except (PersistentFailure, KafkaException) as error:
        LOGGER.error("Arrêt sans validation de l'offset en cours : %s", error)
        code = 1
    finally:
        consumer.close()
        remaining = publisher.close()
        writer.close()
        projector.close()
        LOGGER.info("Consommateur arrêté (code %d) ; bilan : %s ; rejets non confirmés : %d",
                    code, dict(service.stats), remaining)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
