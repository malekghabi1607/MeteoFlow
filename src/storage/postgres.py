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


# Une seule requête : toutes les valeurs proviennent du même instantané PostgreSQL.
# Dernière mesure : horodatage décroissant, puis current (rang 2) avant archive (rang 1).
PROJECTION = """
WITH latest AS (
    SELECT DISTINCT ON (station_id)
        station_id, observed_at, source, temperature_c, humidity_pct, wind_speed_kmh
    FROM measurements
    ORDER BY station_id, observed_at DESC, CASE source WHEN 'current' THEN 2 ELSE 1 END DESC
), counts AS (
    SELECT station_id, count(*) AS measurement_count FROM measurements GROUP BY station_id
)
SELECT s.station_id, s.name, l.observed_at, l.source, l.temperature_c, l.humidity_pct, l.wind_speed_kmh,
       COALESCE(c.measurement_count, 0),
       (SELECT count(*) FROM measurements),
       (SELECT round(avg(temperature_c), 2) FROM latest WHERE temperature_c IS NOT NULL),
       (SELECT count(temperature_c) FROM latest),
       (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint,
       (SELECT system_identifier::text FROM pg_control_system())
FROM stations s
LEFT JOIN latest l USING (station_id)
LEFT JOIN counts c USING (station_id)
WHERE %(all)s OR s.station_id = ANY(%(ids)s)
ORDER BY s.station_id
"""

# Clé du verrou consultatif qui sérialise toutes les écritures de la projection Redis.
PROJECTION_LOCK = 7_446_011


def read_projection(connection, station_ids=None) -> dict:
    """Lit la projection Redis depuis PostgreSQL ; None = toutes les stations."""
    rows = connection.execute(PROJECTION, {"all": station_ids is None, "ids": list(station_ids or [])}).fetchall()
    if not rows:
        raise ValueError("Station inconnue pour la projection")
    first = rows[0]
    return {
        "stations": [{
            "station_id": r[0], "name": r[1], "observed_at": r[2], "source": r[3],
            "temperature_c": r[4], "humidity_pct": r[5], "wind_speed_kmh": r[6], "measurement_count": r[7],
        } for r in rows],
        "total_count": first[8],
        "average_latest_temperature_c": first[9],
        "temperature_station_count": first[10],
        "version": first[11],
        "identity": first[12],
    }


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
