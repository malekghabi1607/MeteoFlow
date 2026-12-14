import json
import logging
import signal
import threading
from base64 import b64encode
from datetime import datetime

from src.common.models import utc_iso


LOGGER = logging.getLogger(__name__)
REJECT_SCHEMA_VERSION = 1


def install_stop_handlers(stop: threading.Event) -> None:
    """SIGINT et SIGTERM demandent un arrêt propre au lieu d'interrompre le traitement en cours."""

    def handler(signum, frame):
        LOGGER.info("Signal %s reçu : arrêt propre demandé", signal.Signals(signum).name)
        stop.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, handler)


def raw_content(data: bytes | None) -> tuple[str | None, str | None]:
    """Conserve un contenu Kafka à l'identique : texte UTF-8, sinon base64."""
    if data is None:
        return None, None
    try:
        return "utf-8", data.decode("utf-8")
    except UnicodeDecodeError:
        return "base64", b64encode(data).decode("ascii")


def reject_record(*, stage: str, reason: str, rejected_at: datetime, reject_id: str,
                  key: bytes | str | None, payload, payload_encoding: str | None,
                  topic: str | None = None, partition: int | None = None, offset: int | None = None) -> str:
    if isinstance(key, bytes):
        key_encoding, key = raw_content(key)
    else:
        key_encoding = None if key is None else "utf-8"
    return json.dumps({
        "schema_version": REJECT_SCHEMA_VERSION,
        "reject_id": reject_id,
        "stage": stage,
        "reason": reason,
        "topic": topic,
        "partition": partition,
        "offset": offset,
        "key": key,
        "key_encoding": key_encoding,
        "payload": payload,
        "payload_encoding": payload_encoding,
        "rejected_at": utc_iso(rejected_at),
    }, ensure_ascii=False, allow_nan=False)
