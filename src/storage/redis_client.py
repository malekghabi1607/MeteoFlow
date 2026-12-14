from redis import Redis

from src.common.config import Settings


def connect(settings: Settings) -> Redis:
    return Redis.from_url(
        settings.redis_url, decode_responses=True, socket_connect_timeout=5, socket_timeout=5
    )
