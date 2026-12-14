import psycopg
from psycopg.rows import dict_row

from src.common.config import Settings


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
