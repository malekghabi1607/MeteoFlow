import json
from hashlib import sha256

from psycopg.types.json import Jsonb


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
              sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest())
             for station, stamp, reason, payload in rejects),
        )
    return inserted, changed - inserted, len(measures) - changed
