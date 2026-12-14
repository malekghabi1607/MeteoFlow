"""Lecture seule de l'historique PostgreSQL pour le tableau de bord."""
from datetime import UTC, date, datetime, time, timedelta

import pandas as pd
from psycopg import sql

from src.dashboard.data_redis import STATIONS


VARIABLES = {
    "temperature_c": ("Température", "°C"),
    "humidity_pct": ("Humidité relative", "%"),
    "wind_speed_kmh": ("Vitesse du vent", "km/h"),
}
SOURCES = {
    "Toutes les sources": None,
    "archive — horaire (lot et rejeu)": "archive",
    "current — 15 min (collecte live)": "current",
}
SOURCE_LABELS = {"archive": "archive, horaire", "current": "current, 15 min"}
HISTORY_COLUMNS = ["observed_at", "station_id", "source", *VARIABLES]


class InvalidFilter(ValueError):
    """Filtre incohérent : message affiché tel quel à l'utilisateur."""


def period_bounds(start: date, end: date) -> tuple[datetime, datetime]:
    """Période UTC [début 00:00, lendemain de la fin 00:00[ : la journée de fin est incluse."""
    if start is None or end is None:
        raise InvalidFilter("Choisir une date de début et une date de fin.")
    if start > end:
        raise InvalidFilter("La date de début doit précéder ou égaler la date de fin.")
    return (datetime.combine(start, time.min, UTC), datetime.combine(end + timedelta(days=1), time.min, UTC))


def check_filters(stations, variable=None, source=None):
    if not stations:
        raise InvalidFilter("Sélectionner au moins une ville.")
    if any(station not in STATIONS for station in stations):
        raise InvalidFilter("Ville inconnue.")
    if variable is not None and variable not in VARIABLES:
        raise InvalidFilter("Variable inconnue.")
    if source not in (None, "archive", "current"):
        raise InvalidFilter("Source inconnue.")


def date_bounds(connection) -> tuple[date, date] | None:
    first, last = connection.execute("SELECT min(observed_at), max(observed_at) FROM measurements").fetchone()
    if first is None:
        return None
    return first.astimezone(UTC).date(), last.astimezone(UTC).date()


def fetch_history(connection, stations, start: date, end: date, source: str | None) -> pd.DataFrame:
    check_filters(stations, source=source)
    lower, upper = period_bounds(start, end)
    rows = connection.execute(
        "SELECT observed_at, station_id, source, temperature_c, humidity_pct, wind_speed_kmh "
        "FROM measurements WHERE station_id = ANY(%s) AND observed_at >= %s AND observed_at < %s "
        "AND (%s::text IS NULL OR source = %s) ORDER BY observed_at, station_id, source",
        (list(stations), lower, upper, source, source),
    ).fetchall()
    frame = pd.DataFrame(rows, columns=HISTORY_COLUMNS)
    for column in VARIABLES:
        frame[column] = pd.to_numeric(frame[column], errors="coerce").astype("float64")
    frame["observed_at"] = pd.to_datetime(frame["observed_at"], utc=True)
    return frame


def summarize(frame: pd.DataFrame, variable: str) -> dict:
    """Statistiques sur les seules valeurs disponibles (les valeurs absentes sont ignorées)."""
    values = frame[variable].dropna() if len(frame) else pd.Series(dtype="float64")
    return {
        "rows": len(frame), "values": int(values.count()),
        "minimum": float(values.min()) if len(values) else None,
        "maximum": float(values.max()) if len(values) else None,
        "average": float(values.mean()) if len(values) else None,
    }


def compare_stations(connection, stations, start: date, end: date, source: str | None, variable: str) -> pd.DataFrame:
    """Minimum, maximum, moyenne et nombre de mesures par ville, calculés par PostgreSQL."""
    check_filters(stations, variable, source)
    lower, upper = period_bounds(start, end)
    column = sql.Identifier(variable)
    query = sql.SQL(
        "SELECT station_id, count(*), count({c}), min({c}), max({c}), round(avg({c}), 2) "
        "FROM measurements WHERE station_id = ANY(%s) AND observed_at >= %s AND observed_at < %s "
        "AND (%s::text IS NULL OR source = %s) GROUP BY station_id"
    ).format(c=column)
    found = {row[0]: row[1:] for row in connection.execute(query, (list(stations), lower, upper, source, source))}
    records = []
    for station in stations:
        count, values, minimum, maximum, average = found.get(station, (0, 0, None, None, None))
        records.append({
            "station_id": station, "Ville": STATIONS[station], "Mesures": count, "Valeurs disponibles": values,
            "Minimum": _float(minimum), "Moyenne": _float(average), "Maximum": _float(maximum),
        })
    return pd.DataFrame(records)


def _float(value):
    return None if value is None else float(value)
