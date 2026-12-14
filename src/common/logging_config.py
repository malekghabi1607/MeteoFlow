import logging
import time


class UTCFormatter(logging.Formatter):
    converter = time.gmtime


def configure_logging(level: str) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(UTCFormatter(
        "%(asctime)sZ %(levelname)s %(name)s %(message)s", "%Y-%m-%dT%H:%M:%S"
    ))
    logging.basicConfig(level=level, handlers=[handler])
