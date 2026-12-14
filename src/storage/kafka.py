from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient

from src.common.config import Settings


def create_producer(settings: Settings) -> Producer:
    return Producer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "acks": "all",
        "enable.idempotence": True,
    })


def create_consumer(settings: Settings) -> Consumer:
    return Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.kafka_consumer_group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })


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
