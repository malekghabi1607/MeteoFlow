import json
from hashlib import sha256

from psycopg.types.json import Jsonb

from src.storage.postgres import UPSERT


def missing_hours(connection, station_id, expected):
    if not expected:
        return []
    last = connection.execute(
        "SELECT max(observed_at) FROM measurements WHERE station_id = %s AND source = 'archive' "
        "AND observed_at BETWEEN %s AND %s",
        (station_id, expected[0], expected[-1]),
    ).fetchone()[0]
    if last is None:
        return expected
    rows = connection.execute(
        "SELECT observed_at FROM measurements WHERE station_id = %s AND source = 'archive' "
        "AND observed_at BETWEEN %s AND %s",
        (station_id, expected[0], last),
    )
    present = {row[0] for row in rows}
    return [hour for hour in expected if hour not in present]


def _reject_hash(station, payload):
    # Les rejets de ligne portent déjà la station. Garder leur empreinte historique.
    if not isinstance(payload, dict) or payload.get("station_id") != station:
        payload = [station, payload]
    return sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def store_station(connection, measures, rejects):
    measures = list(measures)
    with connection.transaction(), connection.cursor() as cursor:
        inserted = 0
        if measures:
            station = measures[0].station_id
            cursor.execute("SELECT station_id FROM stations WHERE station_id = %s FOR UPDATE", (station,))
            cursor.execute(
                "SELECT observed_at FROM measurements WHERE station_id = %s AND source = 'archive' "
                "AND observed_at = ANY(%s)",
                (station, [m.observed_at for m in measures]),
            )
            inserted = len(measures) - len(cursor.fetchall())
        cursor.executemany(UPSERT, (
            (m.station_id, m.observed_at, m.source, m.temperature_c, m.humidity_pct, m.wind_speed_kmh)
            for m in measures
        ))
        changed = cursor.rowcount
        cursor.executemany(
            "INSERT INTO rejects (station_id, observed_at, reason, payload, payload_hash) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (payload_hash, reason) DO NOTHING",
            ((station, stamp, reason, Jsonb(payload),
              _reject_hash(station, payload))
             for station, stamp, reason, payload in rejects),
        )
    return inserted, changed - inserted, len(measures) - changed
