from time import monotonic

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient

from src.common.config import Settings


class DeliveryError(RuntimeError):
    """Au moins une publication n'a pas été confirmée par Kafka."""


def create_producer(settings: Settings, client_id: str = "meteoflow") -> Producer:
    timeout_ms = int(settings.kafka_delivery_timeout_seconds * 1000)
    return Producer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": timeout_ms,
        "request.timeout.ms": min(timeout_ms, 30000),
    })


def create_consumer(settings: Settings) -> Consumer:
    return Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.kafka_consumer_group,
        "client.id": "meteoflow-consumer",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    })


class Publisher:
    """Publie un groupe de messages et ne rend la main qu'une fois chacun confirmé."""

    def __init__(self, producer, flush_timeout: float):
        self.producer = producer
        self.flush_timeout = flush_timeout

    def publish(self, messages) -> int:
        reports = []

        def on_delivery(error, message):
            reports.append(error)

        sent = 0
        try:
            for topic, key, value in messages:
                deadline = monotonic() + self.flush_timeout
                while True:
                    try:
                        self.producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
                        break
                    except BufferError:
                        remaining = deadline - monotonic()
                        if remaining <= 0:
                            raise DeliveryError("file Kafka saturée") from None
                        self.producer.poll(min(0.5, remaining))
                sent += 1
                self.producer.poll(0)
        except KafkaException as error:
            raise DeliveryError(f"publication refusée : {error}") from None
        finally:
            remaining = self.producer.flush(self.flush_timeout)
        errors = [error for error in reports if error is not None]
        confirmed = len(reports) - len(errors)
        if remaining or errors or confirmed != sent:
            reason = errors[0] if errors else f"{remaining} en attente"
            raise DeliveryError(f"{confirmed}/{sent} publications confirmées ({reason})")
        return confirmed

    def close(self) -> int:
        return self.producer.flush(self.flush_timeout)


def check_topics(settings: Settings) -> None:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    topics = admin.list_topics(timeout=10).topics
    for name, partitions in (
        (settings.kafka_measurements_topic, settings.kafka_partitions),
        (settings.kafka_rejects_topic, 1),
    ):
        topic = topics.get(name)
        if topic is None or topic.error or len(topic.partitions) != partitions:
            raise ValueError(f"Topic indisponible ou nombre de partitions incorrect : {name}")
        if any(part.error or part.leader < 0 or len(part.replicas) != 1
               for part in topic.partitions.values()):
            raise ValueError(f"Partitions indisponibles ou réplication incorrecte : {name}")
