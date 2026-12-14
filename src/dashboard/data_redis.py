"""Lecture seule des indicateurs Redis (projection de PostgreSQL)."""
from datetime import UTC, datetime

from src.storage.redis_client import read_indicators


# Ordre d'affichage du référentiel (identifiants de la table stations).
STATIONS = {"paris": "Paris", "lille": "Lille", "lyon": "Lyon", "annecy": "Annecy", "geneve": "Genève"}


def _number(value):
    try:
        return None if value in (None, "") else float(value)
    except ValueError:
        return None


def _timestamp(value):
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC) if value else None
    except ValueError:
        return None


def read_current(client, prefix: str) -> dict:
    """Dernières mesures, compteurs et classement ; une valeur absente reste None, jamais zéro."""
    raw = read_indicators(client, prefix, list(STATIONS))
    stations = []
    for station_id, name in STATIONS.items():
        latest, stats = raw["latest"][station_id], raw["stats"][station_id]
        stations.append({
            "station_id": station_id, "name": latest.get("name") or name,
            "observed_at": _timestamp(latest.get("observed_at")), "source": latest.get("source"),
            "temperature_c": _number(latest.get("temperature_c")),
            "humidity_pct": _number(latest.get("humidity_pct")),
            "wind_speed_kmh": _number(latest.get("wind_speed_kmh")),
            "measurement_count": int(stats["measurement_count"]) if stats.get("measurement_count") else None,
        })
    total = raw["global"].get("measurement_count")
    return {
        "stations": stations,
        "total_count": int(total) if total else None,
        "average_latest_temperature_c": _number(raw["global"].get("average_latest_temperature_c")),
        "tracked_stations": sum(1 for s in raw["stats"].values() if s),
        "stations_with_measurements": sum(1 for s in stations if s["observed_at"] is not None),
        "ranking": [(station, STATIONS.get(station, station), score) for station, score in raw["ranking"]],
        "updated_at": _timestamp(raw["meta"].get("updated_at")),
        "rebuilt_at": _timestamp(raw["meta"].get("rebuilt_at")),
        "latest_observed_at": max((s["observed_at"] for s in stations if s["observed_at"]), default=None),
        "available": bool(raw["meta"]),
    }
