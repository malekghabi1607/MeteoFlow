import os
from dataclasses import dataclass, field
from math import isfinite
from pathlib import Path
from urllib.parse import urlsplit


MODES = frozenset({"replay", "live", "test"})
MAIN_PROJECT = "meteoflow"


def _number(name, default, *, minimum, maximum=None, convert=int):
    try:
        value = convert(os.environ.get(name, str(default)))
    except ValueError:
        raise ValueError(f"{name}: nombre invalide") from None
    if not isfinite(value) or value < minimum or (maximum is not None and value > maximum):
        raise ValueError(f"{name}: valeur hors limites")
    return value


def _text(name, default):
    value = os.environ.get(name, default)
    if not value.strip():
        raise ValueError(f"{name}: valeur vide")
    return value


def _url(name, default, schemes):
    value = _text(name, default)
    try:
        parsed = urlsplit(value)
        if parsed.scheme in schemes and parsed.hostname and (parsed.port is None or parsed.port > 0):
            return value
    except ValueError:
        pass
    raise ValueError(f"{name}: URL invalide")


@dataclass(frozen=True)
class Settings:
    app_mode: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str = field(repr=False)
    kafka_bootstrap_servers: str
    kafka_measurements_topic: str
    kafka_rejects_topic: str
    kafka_consumer_group: str
    kafka_partitions: int
    redis_url: str = field(repr=False)
    archive_url: str
    forecast_url: str
    poll_interval_seconds: int
    replay_interval_seconds: int
    history_days: int
    replay_days: int
    raw_data_dir: Path
    replay_data_dir: Path
    log_level: str
    http_connect_timeout: float
    http_read_timeout: float
    http_max_attempts: int
    http_backoff_seconds: float
    http_max_backoff_seconds: float
    stream_max_attempts: int = 5
    stream_backoff_seconds: float = 1
    stream_max_backoff_seconds: float = 30
    kafka_delivery_timeout_seconds: float = 30
    redis_key_prefix: str = "meteo"
    redis_timeout_seconds: float = 5
    redis_max_attempts: int = 5
    project_name: str = MAIN_PROJECT

    @property
    def is_main_project(self) -> bool:
        return self.project_name == MAIN_PROJECT

    @classmethod
    def from_env(cls):
        mode = _text("APP_MODE", "replay")
        if mode not in MODES:
            raise ValueError("APP_MODE: utiliser replay, live ou test")
        log_level = _text("LOG_LEVEL", "INFO").upper()
        if log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError("LOG_LEVEL: niveau inconnu")
        measurements = _text("KAFKA_MEASUREMENTS_TOPIC", "meteo.measurements")
        rejects = _text("KAFKA_REJECTS_TOPIC", "meteo.rejects")
        if measurements == rejects:
            raise ValueError("Les topics de mesures et de rejets doivent être distincts")
        backoff = _number("HTTP_BACKOFF_SECONDS", 1, minimum=0, convert=float)
        stream_backoff = _number("STREAM_BACKOFF_SECONDS", 1, minimum=0, convert=float)
        prefix = _text("REDIS_KEY_PREFIX", "meteo")
        if not prefix.replace("-", "").replace("_", "").replace(":", "").isalnum():
            raise ValueError("REDIS_KEY_PREFIX: lettres, chiffres, -, _ et : uniquement")
        return cls(
            app_mode=mode,
            postgres_host=_text("POSTGRES_HOST", "postgres"),
            postgres_port=_number("POSTGRES_PORT", 5432, minimum=1, maximum=65535),
            postgres_db=_text("POSTGRES_DB", "meteoflow"),
            postgres_user=_text("POSTGRES_USER", "meteoflow"),
            postgres_password=_text("POSTGRES_PASSWORD", ""),
            kafka_bootstrap_servers=_text("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            kafka_measurements_topic=measurements,
            kafka_rejects_topic=rejects,
            kafka_consumer_group=_text("KAFKA_CONSUMER_GROUP", "meteo-consumer"),
            kafka_partitions=_number("KAFKA_PARTITIONS", 3, minimum=3, maximum=3),
            redis_url=_url("REDIS_URL", "redis://redis:6379/0", {"redis", "rediss"}),
            archive_url=_url("OPEN_METEO_ARCHIVE_URL", "https://archive-api.open-meteo.com/v1/archive", {"https"}),
            forecast_url=_url("OPEN_METEO_FORECAST_URL", "https://api.open-meteo.com/v1/forecast", {"https"}),
            poll_interval_seconds=_number("POLL_INTERVAL_SECONDS", 900, minimum=1),
            replay_interval_seconds=_number("REPLAY_INTERVAL_SECONDS", 2, minimum=1),
            history_days=_number("HISTORY_DAYS", 30, minimum=30),
            replay_days=_number("REPLAY_DAYS", 2, minimum=2),
            raw_data_dir=Path(_text("RAW_DATA_DIR", "data/raw")),
            replay_data_dir=Path(_text("REPLAY_DATA_DIR", "data/replay")),
            log_level=log_level,
            http_connect_timeout=_number("HTTP_CONNECT_TIMEOUT", 5, minimum=0.1, convert=float),
            http_read_timeout=_number("HTTP_READ_TIMEOUT", 20, minimum=0.1, convert=float),
            http_max_attempts=_number("HTTP_MAX_ATTEMPTS", 3, minimum=1, maximum=10),
            http_backoff_seconds=backoff,
            http_max_backoff_seconds=_number("HTTP_MAX_BACKOFF_SECONDS", 60, minimum=backoff, convert=float),
            stream_max_attempts=_number("STREAM_MAX_ATTEMPTS", 5, minimum=1, maximum=20),
            stream_backoff_seconds=stream_backoff,
            stream_max_backoff_seconds=_number("STREAM_MAX_BACKOFF_SECONDS", 30, minimum=stream_backoff,
                                               convert=float),
            kafka_delivery_timeout_seconds=_number("KAFKA_DELIVERY_TIMEOUT_SECONDS", 30, minimum=1, maximum=300,
                                                   convert=float),
            redis_key_prefix=prefix,
            redis_timeout_seconds=_number("REDIS_TIMEOUT_SECONDS", 5, minimum=0.1, maximum=60, convert=float),
            redis_max_attempts=_number("REDIS_MAX_ATTEMPTS", 5, minimum=1, maximum=20),
            project_name=_text("METEOFLOW_PROJECT", MAIN_PROJECT),
        )
