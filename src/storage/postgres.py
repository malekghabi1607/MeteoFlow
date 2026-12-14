import psycopg
from psycopg.rows import dict_row

from src.common.config import Settings


# Clé naturelle (D-15) ; une ligne identique n'est pas réécrite.
UPSERT = """
INSERT INTO measurements AS existing
    (station_id, observed_at, source, temperature_c, humidity_pct, wind_speed_kmh)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (station_id, observed_at, source) DO UPDATE SET
    temperature_c = excluded.temperature_c,
    humidity_pct = excluded.humidity_pct,
    wind_speed_kmh = excluded.wind_speed_kmh,
    ingested_at = now()
WHERE (existing.temperature_c, existing.humidity_pct, existing.wind_speed_kmh)
    IS DISTINCT FROM (excluded.temperature_c, excluded.humidity_pct, excluded.wind_speed_kmh)
"""


def upsert_measurement(connection, measurement) -> str:
    """Écrit une mesure dans sa propre transaction et retourne inserted, updated ou unchanged."""
    with connection.transaction():
        row = connection.execute(UPSERT + "RETURNING (xmax = 0)", (
            measurement.station_id, measurement.observed_at, measurement.source,
            measurement.temperature_c, measurement.humidity_pct, measurement.wind_speed_kmh,
        )).fetchone()
    if row is None:
        return "unchanged"
    return "inserted" if row[0] else "updated"


def connect(settings: Settings):
    return psycopg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
        connect_timeout=5,
        options="-c timezone=UTC",
    )


def check_postgres(settings: Settings) -> None:
    with connect(settings) as connection:
        connection.execute("SELECT 1").fetchone()


def read_stations(settings: Settings, station_ids: list[str] | None = None) -> list[dict]:
    with connect(settings) as connection, connection.cursor(row_factory=dict_row) as cursor:
        if station_ids is None:
            cursor.execute("SELECT station_id, name, latitude, longitude FROM stations ORDER BY station_id")
        else:
            cursor.execute(
                "SELECT station_id, name, latitude, longitude FROM stations "
                "WHERE station_id = ANY(%s) ORDER BY station_id",
                (station_ids,),
            )
        return cursor.fetchall()
