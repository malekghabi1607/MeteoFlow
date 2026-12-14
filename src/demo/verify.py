"""Vérification automatique de la démonstration (D-72) : PostgreSQL, Redis, Kafka et statut du rejeu.

Codes de sortie : 0 conforme, 1 échec, 3 démonstration encore en cours.
Les valeurs attendues viennent du manifeste et du fichier de rejeu versionnés, jamais de constantes.
"""
import json
import sys
from pathlib import Path
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

from confluent_kafka import Consumer, TopicPartition

from src.common.config import Settings
from src.dashboard.data_redis import read_current
from src.storage.kafka import check_topics
from src.storage.postgres import connect, read_projection
from src.storage.redis_client import connect as connect_redis

OK, FAILED, IN_PROGRESS = 0, 1, 3


@dataclass
class Check:
    group: str
    label: str
    passed: bool
    detail: str


def expectations(directory: Path) -> dict:
    """Attendus tirés du manifeste ; moyenne recalculée sur la dernière heure du fichier de rejeu."""
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    stations = [s["station_id"] for s in manifest["stations"]]
    latest = {}
    for line in (directory / "measurements.jsonl").read_text(encoding="utf-8").splitlines():
        if line.strip():
            row = json.loads(line)
            if row["station_id"] not in latest or row["observed_at"] > latest[row["station_id"]]["observed_at"]:
                latest[row["station_id"]] = row
    temperatures = [Decimal(str(r["temperature_c"])) for r in latest.values() if r.get("temperature_c") is not None]
    average = (sum(temperatures) / len(temperatures)).quantize(Decimal("0.01"), ROUND_HALF_UP)
    total = manifest["total_measurements"]
    return {"stations": stations, "total": total, "replay": manifest["replay_measurements"],
            "per_station": total // len(stations), "average": float(average)}


def gather(settings: Settings) -> dict:
    facts = {}
    with connect(settings) as db:
        db.read_only = True
        facts["stations"] = db.execute("SELECT count(*) FROM stations").fetchone()[0]
        facts["total"], facts["distinct"] = db.execute(
            "SELECT count(*), count(DISTINCT (station_id, observed_at, source)) FROM measurements").fetchone()
        facts["per_station"] = dict(db.execute(
            "SELECT station_id, count(*) FROM measurements GROUP BY station_id").fetchall())
        facts["batch_rejects"] = db.execute("SELECT count(*) FROM rejects").fetchone()[0]
        projection = read_projection(db)
    with connect_redis(settings) as redis:
        facts["redis"] = read_current(redis, settings.redis_key_prefix)
    facts["mismatches"] = compare(projection, facts["redis"])
    try:
        check_topics(settings)
        facts["topics"] = (True, f"{settings.kafka_measurements_topic} : {settings.kafka_partitions} partitions, "
                                 f"{settings.kafka_rejects_topic} : 1 partition")
    except Exception as error:  # noqa: BLE001 — message rapporté tel quel
        facts["topics"] = (False, str(error))
    facts.update(kafka_offsets(settings))
    path = settings.raw_data_dir / "producer-replay-status.json"
    facts["producer"] = json.loads(path.read_text(encoding="utf-8")) if path.exists() else None
    return facts


def compare(projection: dict, current: dict) -> list[str]:
    """Écarts entre Redis et la projection lue dans PostgreSQL au même instant logique."""
    issues = []
    shown = {s["station_id"]: s for s in current["stations"]}
    for station in projection["stations"]:
        redis = shown.get(station["station_id"], {})
        if redis.get("observed_at") != station["observed_at"] or redis.get("source") != station["source"]:
            issues.append(f"dernière mesure {station['station_id']}")
        if redis.get("measurement_count") != station["measurement_count"]:
            issues.append(f"compteur {station['station_id']}")
        for field in ("temperature_c", "humidity_pct", "wind_speed_kmh"):
            expected = None if station[field] is None else float(station[field])
            if redis.get(field) != expected:
                issues.append(f"{field} {station['station_id']}")
    if current["total_count"] != projection["total_count"]:
        issues.append("compteur global")
    average = projection["average_latest_temperature_c"]
    if current["average_latest_temperature_c"] != (None if average is None else float(average)):
        issues.append("moyenne")
    ranked = {(s["station_id"], float(s["temperature_c"])) for s in projection["stations"] if s["temperature_c"] is not None}
    if {(station, round(score, 2)) for station, _, score in current["ranking"]} != ranked:
        issues.append("classement")
    return issues


def kafka_offsets(settings: Settings) -> dict:
    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap_servers,
                         "group.id": settings.kafka_consumer_group, "enable.auto.commit": False})
    try:
        topic = settings.kafka_measurements_topic
        partitions = [TopicPartition(topic, p) for p in range(settings.kafka_partitions)]
        committed = consumer.committed(partitions, timeout=10)
        produced, lag = 0, 0
        for tp in committed:
            _, high = consumer.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=10)
            produced += high
            lag += high - max(tp.offset, 0)
        _, rejects = consumer.get_watermark_offsets(TopicPartition(settings.kafka_rejects_topic, 0), timeout=10)
        return {"produced": produced, "lag": lag, "stream_rejects": rejects}
    finally:
        consumer.close()


def evaluate(facts: dict, expected: dict) -> tuple[int, list[Check]]:
    producer, redis = facts["producer"], facts["redis"]
    n = len(expected["stations"])
    checks = [
        Check("PostgreSQL", "stations", facts["stations"] == n, f"{facts['stations']} / {n}"),
        Check("PostgreSQL", "mesures distinctes", facts["distinct"] == expected["total"],
              f"{facts['distinct']} / {expected['total']}"),
        Check("PostgreSQL", "aucun doublon", facts["total"] == facts["distinct"],
              f"{facts['total']} lignes, {facts['distinct']} clés distinctes"),
        Check("PostgreSQL", "mesures par ville",
              all(facts["per_station"].get(s) == expected["per_station"] for s in expected["stations"]),
              ", ".join(f"{s} {facts['per_station'].get(s, 0)}" for s in expected["stations"])),
        Check("PostgreSQL", "aucun rejet batch", facts["batch_rejects"] == 0, f"{facts['batch_rejects']} rejet(s)"),
        Check("Redis", "dernières mesures", redis["stations_with_measurements"] == n,
              f"{redis['stations_with_measurements']} / {n}"),
        Check("Redis", "villes classées", len(redis["ranking"]) == n, f"{len(redis['ranking'])} / {n}"),
        Check("Redis", "compteur global", redis["total_count"] == expected["total"],
              f"{redis['total_count']} / {expected['total']}"),
        Check("Redis", "compteurs par ville",
              all(s["measurement_count"] == expected["per_station"] for s in redis["stations"]),
              ", ".join(f"{s['station_id']} {s['measurement_count']}" for s in redis["stations"])),
        Check("Redis", "moyenne des dernières températures",
              redis["average_latest_temperature_c"] is not None
              and abs(redis["average_latest_temperature_c"] - expected["average"]) < 0.005,
              f"{redis['average_latest_temperature_c']} °C, attendu {expected['average']} °C"),
        Check("Redis", "cohérence avec PostgreSQL", not facts["mismatches"],
              "identique" if not facts["mismatches"] else "écarts : " + ", ".join(facts["mismatches"])),
        Check("Kafka", "topics et partitions", facts["topics"][0], facts["topics"][1]),
        Check("Kafka", "retard de consommation nul", facts["lag"] == 0, f"retard {facts['lag']}"),
        Check("Kafka", "aucun rejet du flux", facts["stream_rejects"] == 0,
              f"{facts['stream_rejects']} message(s) dans meteo.rejects"),
        Check("Kafka", "producteur terminé",
              bool(producer) and producer.get("status") == "completed"
              and facts["produced"] >= expected["replay"]
              and producer.get("published") == producer.get("expected") == expected["replay"],
              "statut absent" if not producer else
              f"{producer.get('status')}, {producer.get('published')}/{producer.get('expected')} publications, offsets hauts cumulés {facts['produced']}, "
              f"{producer.get('duration_seconds')} s"),
    ]
    if producer and producer.get("status") in ("failed", "interrupted"):
        return FAILED, checks
    pending = producer is None or facts["lag"] > 0 or facts["distinct"] < expected["total"]
    if pending and facts["distinct"] <= expected["total"] and facts["total"] == facts["distinct"]:
        return IN_PROGRESS, checks
    return (OK if all(c.passed for c in checks) else FAILED), checks


def main() -> int:
    settings = Settings.from_env()
    try:
        facts = gather(settings)
    except Exception as error:  # noqa: BLE001 — base indisponible : la démonstration n'est pas prête
        print(f"EN COURS : sources pas encore disponibles ({type(error).__name__}: {error})")
        return IN_PROGRESS
    code, checks = evaluate(facts, expectations(settings.replay_data_dir))
    for check in checks:
        print(f"[{'OK' if check.passed else 'ÉCHEC':5}] {check.group:10} {check.label} : {check.detail}")
    summary = {OK: "CONFORME", FAILED: "ÉCHEC", IN_PROGRESS: "EN COURS"}[code]
    print(f"BILAN : {summary} ({facts['distinct']} mesures dans PostgreSQL, retard Kafka {facts['lag']})")
    return code


if __name__ == "__main__":
    sys.exit(main())
