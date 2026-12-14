"""Producteur Kafka : rejeu hors ligne du jeu versionné (par défaut) ou conditions actuelles Open-Meteo."""
import argparse
import json
import logging
import random
import threading
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from itertools import groupby
from pathlib import Path
from time import monotonic
from uuid import uuid4

import psycopg
import requests
from confluent_kafka import KafkaException

from src.batch.archive import normalize
from src.common.config import Settings
from src.common.logging_config import configure_logging
from src.common.models import Measurement, MeasurementEvent, utc_iso
from src.common.open_meteo import VARIABLES, OpenMeteoClient, OpenMeteoError
from src.common.validation import STATION_IDS, InvalidMeasurement, validate_measurement
from src.storage.kafka import DeliveryError, Publisher, create_producer
from src.storage.postgres import read_stations
from src.streaming.common import install_stop_handlers, reject_record


LOGGER = logging.getLogger("src.streaming.producer")
FIELDS = dict(zip(("temperature_c", "humidity_pct", "wind_speed_kmh"), VARIABLES, strict=True))


class ReplayError(ValueError):
    """Le jeu de rejeu est absent, altéré ou incohérent."""


def now_utc() -> datetime:
    return datetime.now(UTC)


def event_message(topic: str, measurement: Measurement, mode: str, produced_at: datetime):
    return topic, measurement.station_id, MeasurementEvent(measurement, mode, produced_at).to_json()


# --------------------------------------------------------------------- rejeu
def load_replay(directory: Path) -> list[list[Measurement]]:
    """Lit data/replay/, contrôle les empreintes et la concordance avec les réponses originales."""
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    contents = {}
    for name in ("archive.jsonl", "measurements.jsonl"):
        data = (directory / name).read_bytes()
        if sha256(data).hexdigest() != manifest["sha256"][name]:
            raise ReplayError(f"Empreinte SHA-256 incorrecte : {name}")
        contents[name] = data
    start = date.fromisoformat(manifest["replay_start_date"])
    end = date.fromisoformat(manifest["end_date"])
    try:
        measures = [validate_measurement(json.loads(line))
                    for line in contents["measurements.jsonl"].splitlines()]
    except (ValueError, InvalidMeasurement) as error:
        raise ReplayError(f"Mesure de rejeu invalide : {error}") from None
    expected = {}
    for line in contents["archive.jsonl"].splitlines():
        valid, rejects = normalize(json.loads(line), start, end)
        if rejects:
            raise ReplayError("Réponse originale invalide dans archive.jsonl")
        expected.update({(m.station_id, m.observed_at): m for m in valid.values()})
    found = {(m.station_id, m.observed_at): m for m in measures}
    if len(found) != len(measures) or found != expected:
        raise ReplayError("Le fichier de rejeu ne correspond pas aux réponses originales")
    if len(measures) != manifest["replay_measurements"] or any(m.source != "archive" for m in measures):
        raise ReplayError("Nombre de mesures ou source incompatible avec le manifeste")
    ordered = sorted(measures, key=lambda m: (m.observed_at, m.station_id))
    groups = [list(group) for _, group in groupby(ordered, key=lambda m: m.observed_at)]
    first = datetime.combine(start, datetime.min.time(), UTC)
    if any(group[0].observed_at != first + timedelta(hours=index)
           or {m.station_id for m in group} != STATION_IDS or len(group) != len(STATION_IDS)
           for index, group in enumerate(groups)):
        raise ReplayError("Groupes horaires incomplets ou non consécutifs")
    return groups


def run_replay(settings: Settings, publisher: Publisher, groups, stop, *, clock=monotonic, now=now_utc,
               mode="replay") -> int:
    """Publie un groupe horaire toutes les REPLAY_INTERVAL_SECONDS et retourne le nombre de confirmations."""
    started = clock()
    published = 0
    for index, group in enumerate(groups):
        delay = started + index * settings.replay_interval_seconds - clock()
        if stop.is_set() or (delay > 0 and stop.wait(delay)):
            break
        published += publisher.publish(
            event_message(settings.kafka_measurements_topic, m, mode, now()) for m in group
        )
        LOGGER.info("Rejeu %02d/%d %s : %d messages confirmés, total %d", index + 1, len(groups),
                    utc_iso(group[0].observed_at), len(group), published)
    return published


def write_status(settings: Settings, status: dict) -> Path:
    """Statut du dernier rejeu, lisible après l'arrêt : completed, interrupted ou failed."""
    path = settings.raw_data_dir / f"producer-{status['mode']}-status.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(status, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)
    return path


# ---------------------------------------------------------------------- test
SYNTHETIC_START = datetime(2000, 1, 1, tzinfo=UTC)


def synthetic_groups(hours: int = 24, seed: int = 20261215) -> list[list[Measurement]]:
    """Mesures synthétiques reproductibles, datées de l'an 2000 pour rester distinctes des données réelles."""
    rng = random.Random(seed)
    return [[
        Measurement(station, SYNTHETIC_START + timedelta(hours=hour), round(rng.uniform(-5, 15), 1),
                    rng.randint(40, 100), round(rng.uniform(0, 40), 1), "current")
        for station in sorted(STATION_IDS)
    ] for hour in range(hours)]


def synthetic_anomalies(topic: str, produced_at: datetime) -> list:
    """Messages volontairement invalides, destinés à meteo.rejects."""
    valid = json.loads(MeasurementEvent(Measurement("lyon", SYNTHETIC_START, 5.0, 80, 10.0, "current"),
                                        "test", produced_at).to_json())
    return [
        (topic, "lyon", json.dumps(valid | {"humidity_pct": 250})),
        (topic, "paris", json.dumps(valid)),
        (topic, "lyon", json.dumps(valid | {"station_id": "rome"})),
        (topic, "lyon", "{not json"),
        (topic, b"lyon", b"\xff\xfe synthetic"),
    ]


# ---------------------------------------------------------------------- live
def current_measurement(station_id: str, response: dict) -> Measurement:
    """Convertit une réponse current déjà contrôlée (UTC, unités) en mesure validée."""
    current = response["current"]
    stamp = datetime.fromisoformat(current["time"])
    if stamp.utcoffset() is None:
        stamp = stamp.replace(tzinfo=UTC)
    return validate_measurement({
        "station_id": station_id, "observed_at": utc_iso(stamp), "source": "current",
        **{field: current[name] for field, name in FIELDS.items()},
    })


def live_cycle(settings: Settings, client: OpenMeteoClient, stations, publisher: Publisher, raw, *,
               now=now_utc) -> dict:
    counts = {"collected": 0, "failed": 0, "rejected": 0, "confirmed": 0}
    messages = []
    for station in stations:
        station_id = station["station_id"]
        try:
            response = client.current(station["latitude"], station["longitude"])
        except OpenMeteoError as error:
            counts["failed"] += 1
            LOGGER.error("%s : collecte impossible (%s), poursuite des autres villes", station_id, error)
            continue
        fetched_at = now()
        raw.write(json.dumps({
            "station_id": station_id, "source": "current", "fetched_at": fetched_at.isoformat(),
            "request": {"url": settings.forecast_url, "latitude": station["latitude"],
                        "longitude": station["longitude"], "timezone": "GMT", "timeformat": "iso8601",
                        "temperature_unit": "celsius", "wind_speed_unit": "kmh", "current": ",".join(VARIABLES)},
            "response": response,
        }, ensure_ascii=False, allow_nan=False) + "\n")
        raw.flush()
        try:
            measurement = current_measurement(station_id, response)
        except (InvalidMeasurement, ValueError) as error:
            counts["rejected"] += 1
            reason = str(error) if isinstance(error, InvalidMeasurement) else "invalid_timestamp:observed_at"
            LOGGER.warning("%s : réponse inexploitable (%s), publiée dans %s", station_id, reason,
                           settings.kafka_rejects_topic)
            reject_id = f"open-meteo:{station_id}:{utc_iso(fetched_at)}"
            messages.append((settings.kafka_rejects_topic, reject_id, reject_record(
                stage="producer", reason=reason, rejected_at=fetched_at, reject_id=reject_id,
                key=station_id, payload=response, payload_encoding="json")))
            continue
        counts["collected"] += 1
        LOGGER.info("%s : %s T=%s °C H=%s %% V=%s km/h", station_id, utc_iso(measurement.observed_at),
                    measurement.temperature_c, measurement.humidity_pct, measurement.wind_speed_kmh)
        messages.append(event_message(settings.kafka_measurements_topic, measurement, "live", fetched_at))
    if messages:
        try:
            counts["confirmed"] = publisher.publish(messages)
        except DeliveryError as error:
            LOGGER.error("Cycle live : publications non confirmées (%s)", error)
    LOGGER.info("Cycle live : %s", counts)
    return counts


def run_live(settings: Settings, client, stations, publisher, stop, raw, *, once=False, clock=monotonic) -> int:
    started = clock()
    cycle = 0
    while not stop.is_set():
        counts = live_cycle(settings, client, stations, publisher, raw)
        cycle += 1
        if once:
            complete = counts["collected"] == len(stations) and counts["confirmed"] == len(stations)
            return 0 if complete else 1
        delay = started + cycle * settings.poll_interval_seconds - clock()
        LOGGER.info("Prochain cycle dans %.0f s", max(0, delay))
        if stop.wait(max(0, delay)):
            break
    return 0


def run_sequence(settings: Settings, publisher: Publisher, stop) -> int:
    """Rejeu des données réelles ou séquence de test ; le statut distingue fin normale et interruption."""
    mode = settings.app_mode
    groups = load_replay(settings.replay_data_dir) if mode == "replay" else synthetic_groups()
    total = sum(map(len, groups))
    LOGGER.info("%s : %d mesures, %d groupes, un groupe toutes les %d s",
                "Rejeu hors ligne" if mode == "replay" else "Mode test synthétique",
                total, len(groups), settings.replay_interval_seconds)
    started_at, started = now_utc(), monotonic()
    status = {"mode": mode, "status": "failed", "expected": total, "published": 0,
              "started_at": utc_iso(started_at)}
    try:
        status["published"] = run_replay(settings, publisher, groups, stop, mode=mode)
        complete = status["published"] == total
        if mode == "test" and complete:
            status["anomalies"] = publisher.publish(synthetic_anomalies(settings.kafka_measurements_topic, now_utc()))
        status["status"] = "completed" if complete else "interrupted"
    finally:
        status.update(finished_at=utc_iso(now_utc()), duration_seconds=round(monotonic() - started, 1))
        path = write_status(settings, status)
    if status["status"] == "completed":
        LOGGER.info("STATUT %s TERMINÉ : %d/%d publications confirmées en %.1f s (%s)", mode.upper(),
                    status["published"], total, status["duration_seconds"], path)
    else:
        LOGGER.warning("STATUT %s INTERROMPU par signal : %d/%d publications confirmées (%s)", mode.upper(),
                       status["published"], total, path)
    return 0


# ---------------------------------------------------------------------- main
def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Producteur Kafka MeteoFlow")
    parser.add_argument("--once", action="store_true", help="mode live : un seul cycle de collecte")
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    configure_logging(settings.log_level)
    if settings.app_mode == "test" and settings.is_main_project:
        parser.error("le mode test est refusé sur l'environnement principal (projet meteoflow) ; "
                     "utiliser un projet Compose isolé (-p)")
    stop = threading.Event()
    install_stop_handlers(stop)
    publisher = Publisher(create_producer(settings, "meteoflow-producer"),
                          settings.kafka_delivery_timeout_seconds + 5)
    try:
        if settings.app_mode in ("replay", "test"):
            return run_sequence(settings, publisher, stop)
        stations = read_stations(settings)
        if {station["station_id"] for station in stations} != STATION_IDS:
            raise ValueError("Référentiel de stations incomplet")
        settings.raw_data_dir.mkdir(parents=True, exist_ok=True)
        raw_path = settings.raw_data_dir / f"current-{uuid4().hex}.jsonl"
        with requests.Session() as session, raw_path.open("x", encoding="utf-8", newline="\n") as raw:
            LOGGER.info("Mode live : %d villes, cycle toutes les %d s, réponses brutes dans %s",
                        len(stations), settings.poll_interval_seconds, raw_path)
            return run_live(settings, OpenMeteoClient(settings, session, stop.wait), stations,
                            publisher, stop, raw, once=args.once)
    except (DeliveryError, ReplayError, ValueError, OSError, KafkaException, psycopg.Error) as error:
        LOGGER.error("Échec du producteur : %s", error if not isinstance(error, psycopg.Error)
                     else type(error).__name__)
        return 1
    finally:
        remaining = publisher.close()
        LOGGER.info("Producteur arrêté, %d message(s) non confirmé(s) à la fermeture", remaining)


if __name__ == "__main__":
    raise SystemExit(main())
