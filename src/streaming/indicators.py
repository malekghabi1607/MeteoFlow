"""Projection Redis des indicateurs, calculée depuis PostgreSQL (source de vérité).

Commande de reconstruction : python -m src.streaming.indicators
"""
import logging
from datetime import UTC, datetime

import psycopg
from redis.exceptions import RedisError

from src.common.config import Settings
from src.common.logging_config import configure_logging
from src.storage.postgres import PROJECTION_LOCK, connect, read_projection
from src.storage.redis_client import StaleProjection, apply_projection, connect as connect_redis


LOGGER = logging.getLogger("src.streaming.indicators")


class ProjectionError(RuntimeError):
    """Échec PostgreSQL ou Redis susceptible de disparaître : l'opération peut être retentée."""


class RedisProjector:
    """Écrit la projection sous le verrou consultatif PostgreSQL PROJECTION_LOCK.

    Les écritures Redis sont ainsi sérialisées et chacune part d'un instantané au moins aussi récent
    que la précédente ; la version (position WAL) permet au script Lua de refuser une projection périmée.
    """

    def __init__(self, settings: Settings, *, pg_connector=connect, redis_connector=connect_redis,
                 now=lambda: datetime.now(UTC)):
        self.settings = settings
        self.pg_connector = pg_connector
        self.redis_connector = redis_connector
        self.now = now
        self.connection = None
        self.redis = None
        self.forced_rebuilds = 0

    def refresh(self, station_id: str) -> int:
        return self._project("update", [station_id])

    def refresh_with_retry(self, station_id: str, *, sleep) -> int:
        """Actualisation après une écriture hors Kafka (batch) : réessais bornés, puis ProjectionError."""
        attempts = self.settings.redis_max_attempts
        for attempt in range(1, attempts + 1):
            try:
                return self.refresh(station_id)
            except ProjectionError as error:
                if attempt == attempts:
                    raise
                LOGGER.warning("Projection Redis %s : tentative %d/%d échouée (%s)", station_id, attempt,
                               attempts, error)
                sleep(min(self.settings.stream_max_backoff_seconds,
                          self.settings.stream_backoff_seconds * 2 ** (attempt - 1)))

    def rebuild(self) -> dict:
        projection = self._project("rebuild", None)
        return projection

    def _project(self, mode, station_ids):
        try:
            if self.connection is None or self.connection.closed:
                self.connection = self.pg_connector(self.settings)
                self.connection.autocommit = True
                self.connection.execute("SET lock_timeout = '30s'")
            if self.redis is None:
                self.redis = self.redis_connector(self.settings)
            self.connection.execute("SELECT pg_advisory_lock(%s)", (PROJECTION_LOCK,))
            try:
                projection = read_projection(self.connection, station_ids)
                try:
                    replaced = apply_projection(self.redis, self.settings.redis_key_prefix, projection,
                                                mode=mode, now=self.now())
                except StaleProjection as error:
                    # Sous le verrou, les versions d'un même cluster ne peuvent que croître : un refus signale
                    # une restauration ou un remplacement de PostgreSQL. Reconstruction forcée des seules clés
                    # MeteoFlow, toujours sous le même verrou.
                    LOGGER.warning("PostgreSQL restauré ou remplacé (%s) : reconstruction forcée de Redis", error)
                    projection = read_projection(self.connection, None)
                    replaced = apply_projection(self.redis, self.settings.redis_key_prefix, projection,
                                                mode="rebuild", now=self.now())
                    self.forced_rebuilds += 1
            finally:
                self.connection.execute("SELECT pg_advisory_unlock(%s)", (PROJECTION_LOCK,))
        except psycopg.Error as error:
            self.close()
            raise ProjectionError(f"PostgreSQL : {type(error).__name__}") from None
        except RedisError as error:
            self.close()
            raise ProjectionError(f"Redis : {type(error).__name__}") from None
        return projection if mode == "rebuild" else replaced

    def close(self) -> None:
        for name in ("connection", "redis"):
            resource = getattr(self, name)
            if resource is not None:
                try:
                    resource.close()
                except (psycopg.Error, RedisError):
                    pass
                setattr(self, name, None)


def summary(projection: dict) -> str:
    counts = {s["station_id"]: s["measurement_count"] for s in projection["stations"]}
    latest = sum(1 for s in projection["stations"] if s["observed_at"] is not None)
    return (f"{projection['total_count']} mesures, par ville {counts}, {latest} dernières mesures, "
            f"{projection['temperature_station_count']} villes classées, moyenne "
            f"{projection['average_latest_temperature_c']} °C, version {projection['version']}")


def main() -> int:
    settings = Settings.from_env()
    configure_logging(settings.log_level)
    projector = RedisProjector(settings)
    try:
        projection = projector.rebuild()
    except (ProjectionError, ValueError) as error:
        LOGGER.error("Reconstruction Redis impossible : %s", error)
        return 1
    finally:
        projector.close()
    LOGGER.info("Redis reconstruit depuis PostgreSQL (préfixe %s) : %s", settings.redis_key_prefix,
                summary(projection))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
