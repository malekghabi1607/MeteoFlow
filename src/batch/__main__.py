import argparse
import json
import logging
from dataclasses import dataclass, fields
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from itertools import groupby
from time import monotonic, sleep
from uuid import uuid4

import psycopg
import requests

from src.batch.archive import collect, hours, normalize, write_jsonl
from src.batch.store import missing_hours, store_station
from src.common.config import Settings
from src.common.logging_config import configure_logging
from src.common.open_meteo import OpenMeteoClient, OpenMeteoError, VARIABLES
from src.common.validation import STATION_IDS
from src.storage.postgres import connect, read_stations
from src.streaming.indicators import ProjectionError, RedisProjector


LOGGER = logging.getLogger(__name__)


@dataclass
class Counts:
    received: int = 0
    valid: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    rejected: int = 0
    missing: int = 0
    errors: int = 0


def publish_dataset(settings, records, start, end):
    initial_end = start + timedelta(days=settings.history_days - 1)
    replay = []
    for record in records:
        measures, rejects = normalize(record, start, end)
        if rejects or set(measures) != set(hours(start, end)):
            raise ValueError(f"Archive incomplete : {record['station_id']}")
        replay.extend(m for t, m in measures.items() if t.date() > initial_end)
    directory = settings.replay_data_dir
    archive = directory / "archive.jsonl"
    measures = directory / "measurements.jsonl"
    write_jsonl(archive, records)
    write_jsonl(measures, (
        json.loads(m.to_json()) for m in sorted(replay, key=lambda m: (m.observed_at, m.station_id))
    ))
    manifest = {
        "api": settings.archive_url,
        "attribution": "Weather data by Open-Meteo.com",
        "attribution_url": "https://open-meteo.com/",
        "license": "CC BY 4.0",
        "license_url": "https://creativecommons.org/licenses/by/4.0/",
        "transformation": "UTC normalization and extraction of the last two days for replay",
        "timezone": "UTC",
        "variables": VARIABLES,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "initial_end_date": initial_end.isoformat(),
        "replay_start_date": (initial_end + timedelta(days=1)).isoformat(),
        "collected_at": max(record["fetched_at"] for record in records),
        "stations": [
            {"station_id": record["station_id"], "latitude": record["request"]["latitude"],
             "longitude": record["request"]["longitude"]} for record in records
        ],
        "initial_measurements": settings.history_days * 24 * len(records),
        "replay_measurements": len(replay),
        "total_measurements": len(hours(start, end)) * len(records),
        "missing_values": {
            name: sum(record["response"]["hourly"][name].count(None) for record in records)
            for name in VARIABLES
        },
        "sha256": {file.name: sha256(file.read_bytes()).hexdigest() for file in (archive, measures)},
    }
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n",
                                             encoding="utf-8", newline="\n")
    LOGGER.info("Jeu complet %s a %s : %d initiales, %d rejeu", start, end,
                manifest["initial_measurements"], len(replay))


def collect_all(settings, client, stations, start, end, raw):
    records = []
    for station in stations:
        try:
            records.append(collect(client, station, start, end, raw, settings.archive_url))
        except OpenMeteoError as error:
            LOGGER.error("%s : %s", station["station_id"], error)
    if len(records) != len(stations):
        raise ValueError("Collecte incomplete")
    return records


def latest_complete(settings, client, stations, candidate, raw):
    for offset in range(14):
        day = candidate - timedelta(days=offset)
        records = collect_all(settings, client, stations, day, day, raw)
        if all(set(normalize(record, day, day)[0]) == set(hours(day, day)) for record in records):
            return day
    raise ValueError("Aucun jour complet dans les 14 derniers jours UTC examines")


def read_dataset(settings):
    directory = settings.replay_data_dir
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    archive = (directory / "archive.jsonl").read_bytes()
    if sha256(archive).hexdigest() != manifest["sha256"]["archive.jsonl"]:
        raise ValueError("Empreinte de l'archive incorrecte")
    records = [json.loads(line) for line in archive.splitlines()]
    if len(records) != len(STATION_IDS) or {r["station_id"] for r in records} != STATION_IDS:
        raise ValueError("Jeu local incomplet ou stations dupliquees")
    start = date.fromisoformat(manifest["start_date"])
    end = date.fromisoformat(manifest["initial_end_date"])
    if (end - start).days + 1 != settings.history_days:
        raise ValueError("HISTORY_DAYS incompatible avec le jeu local")
    return start, end, records


def process(connection, station_ids, expected, fetch, on_stored=None):
    total = Counts()
    started = monotonic()
    for station_id in station_ids:
        counts = Counts()
        station_started = monotonic()
        try:
            measures, rejects = fetch(station_id)
            counts.received = len(measures) + len(rejects)
            counts.valid = len(measures)
            counts.rejected = len(rejects)
            counts.inserted, counts.updated, counts.unchanged = store_station(connection, measures.values(), rejects)
            counts.missing = len(missing_hours(connection, station_id, expected))
            if on_stored is not None:
                on_stored(station_id)
        except ProjectionError as error:
            counts.errors = 1
            LOGGER.error("%s : écritures confirmées mais Redis non actualisé (%s) ; "
                         "relancer python -m src.streaming.indicators", station_id, error)
        except (psycopg.Error, OpenMeteoError, ValueError, OSError) as error:
            counts.errors = 1
            LOGGER.error("%s : %s", station_id, type(error).__name__)
        LOGGER.info("%s : %s, %.3f s", station_id, counts, monotonic() - station_started)
        for field in fields(total):
            setattr(total, field.name, getattr(total, field.name) + getattr(counts, field.name))
    LOGGER.info("Global : %s, %.3f s", total, monotonic() - started)
    return 1 if total.errors or total.missing else 0


def load_replay(settings, connection, raw):
    start, end, records = read_dataset(settings)
    for record in records:
        raw.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
    raw.flush()
    by_station = {record["station_id"]: record for record in records}
    return process(connection, sorted(by_station), hours(start, end),
                   lambda station_id: normalize(by_station[station_id], start, end))


def live(settings, connection, client, stations, end, raw, on_stored=None):
    start = end - timedelta(days=settings.history_days - 1)
    expected = hours(start, end)
    by_station = {station["station_id"]: station for station in stations}

    def fetch(station_id):
        missing = missing_hours(connection, station_id, expected)
        days = sorted({hour.date() for hour in missing})
        measures, rejects = {}, []
        for _, group in groupby(enumerate(days), key=lambda item: item[1].toordinal() - item[0]):
            dates = [day for _, day in group]
            record = collect(client, by_station[station_id], dates[0], dates[-1], raw, settings.archive_url)
            part, invalid = normalize(record, dates[0], dates[-1])
            measures.update(part)
            rejects.extend(invalid)
        return measures, rejects

    return process(connection, sorted(by_station), expected, fetch, on_stored)


def main():
    parser = argparse.ArgumentParser(description="Traitement par lots MeteoFlow")
    parser.add_argument("command", nargs="?", choices=["acquire", "load", "live"])
    parser.add_argument("--end-date", type=date.fromisoformat)
    args = parser.parse_args()
    settings = Settings.from_env()
    configure_logging(settings.log_level)
    command = args.command or {"replay": "load", "live": "live"}.get(settings.app_mode)
    yesterday = datetime.now(UTC).date() - timedelta(days=1)
    if settings.app_mode == "test":
        parser.error("le batch n'ecrit pas de donnees de test")
    if args.end_date is not None and (command == "load" or args.end_date > yesterday):
        parser.error("--end-date est reserve aux commandes en ligne et aux jours UTC termines")
    try:
        settings.raw_data_dir.mkdir(parents=True, exist_ok=True)
        raw_path = settings.raw_data_dir / f"archive-{uuid4().hex}.jsonl"
        with raw_path.open("x", encoding="utf-8", newline="\n") as raw:
            if command == "load":
                with connect(settings) as connection:
                    connection.autocommit = True
                    return load_replay(settings, connection, raw)
            return run_online(settings, command, args.end_date, yesterday, raw)
    except (ValueError, OSError, OpenMeteoError, psycopg.Error) as error:
        LOGGER.error("Echec du batch : %s", error if isinstance(error, (ValueError, OpenMeteoError)) else type(error).__name__)
        return 1


def run_online(settings, command, end_date, yesterday, raw):
    stations = read_stations(settings)
    if {station["station_id"] for station in stations} != STATION_IDS:
        raise ValueError("Referentiel de stations incomplet")
    with requests.Session() as session:
        client = OpenMeteoClient(settings, session)
        end = end_date or latest_complete(settings, client, stations, yesterday, raw)
        if command == "acquire":
            start = end - timedelta(days=settings.history_days + settings.replay_days - 1)
            records = collect_all(settings, client, stations, start, end, raw)
            publish_dataset(settings, records, start, end)
            return 0
        projector = RedisProjector(settings)
        try:
            with connect(settings) as connection:
                connection.autocommit = True
                return live(settings, connection, client, stations, end, raw,
                            on_stored=lambda station_id: projector.refresh_with_retry(station_id, sleep=sleep))
        finally:
            projector.close()


if __name__ == "__main__":
    raise SystemExit(main())
