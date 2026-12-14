import logging

import psycopg
from confluent_kafka import KafkaException
from redis.exceptions import RedisError

from src.common.config import Settings
from src.common.logging_config import configure_logging
from src.common.validation import STATION_IDS
from src.storage.kafka import check_topics
from src.storage.postgres import check_postgres, read_stations
from src.storage.redis_client import connect


def main() -> int:
    logger = logging.getLogger(__name__)
    try:
        settings = Settings.from_env()
        configure_logging(settings.log_level)
        check_postgres(settings)
        if {station["station_id"] for station in read_stations(settings)} != STATION_IDS:
            raise ValueError("Référentiel des stations incomplet")
        logger.info("PostgreSQL : cinq stations disponibles")
        check_topics(settings)
        logger.info("Kafka : deux topics conformes")
        with connect(settings) as redis:
            if not redis.ping():
                raise ValueError("Redis : réponse PING inattendue")
        logger.info("Redis : PING réussi")
        return 0
    except (psycopg.Error, KafkaException, RedisError) as error:
        logger.error("Service indisponible (%s)", type(error).__name__)
    except ValueError as error:
        logger.error("%s", error)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
