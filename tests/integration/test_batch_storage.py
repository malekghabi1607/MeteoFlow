from datetime import UTC, datetime, timedelta

from src.batch.__main__ import process
from src.batch.store import missing_hours, store_station
from src.common.config import Settings
from src.common.models import Measurement
from src.storage.postgres import connect


def measurement(station, stamp, temperature=12):
    return Measurement(station, stamp, temperature, 55, 10, "archive")


def test_upsert_and_gap_recovery():
    first = datetime(1801, 1, 1, tzinfo=UTC)
    middle = first + timedelta(hours=1)
    last = first + timedelta(hours=2)
    with connect(Settings.from_env()) as db:
        try:
            db.execute("SELECT 1")
            initial = [measurement("paris", t) for t in (first, last)]
            assert store_station(db, initial, []) == (2, 0, 0)
            assert store_station(db, initial, []) == (0, 0, 2)
            assert missing_hours(db, "paris", [first, middle, last]) == [middle]
            assert store_station(db, [measurement("paris", middle), measurement("paris", first, 13)], []) == (1, 1, 0)
            assert missing_hours(db, "paris", [first, middle, last]) == []
            assert db.execute("SELECT temperature_c FROM measurements WHERE station_id = %s AND observed_at = %s",
                              ("paris", first)).fetchone() == (13,)
        finally:
            db.rollback()


def test_failed_city_rolls_back_and_next_city_continues():
    stamp = datetime(1802, 1, 1, tzinfo=UTC)
    second = stamp + timedelta(hours=1)
    with connect(Settings.from_env()) as db:
        try:
            db.execute("SELECT 1")
            def fetch(station):
                return {
                    stamp: measurement(station, stamp),
                    second: measurement(station, second, 70 if station == "paris" else 10),
                }, []

            assert process(db, ["paris", "lille"], [stamp, second], fetch) == 1
            assert missing_hours(db, "paris", [stamp, second]) == [stamp, second]
            assert missing_hours(db, "lille", [stamp, second]) == []
        finally:
            db.rollback()


def test_invalid_batch_measurement_recorded_with_raw_payload_and_reason():
    stamp = datetime(1803, 1, 1, tzinfo=UTC)
    payload = {"station_id": "paris", "observed_at": stamp.isoformat(), "source": "archive",
               "temperature_c": 12, "humidity_pct": 250, "wind_speed_kmh": 10}
    with connect(Settings.from_env()) as db:
        try:
            db.execute("SELECT 1")
            assert store_station(db, [], [("paris", stamp, "out_of_range:humidity_pct", payload)]) == (0, 0, 0)
            row = db.execute("SELECT station_id, observed_at, reason, payload FROM rejects "
                             "WHERE observed_at = %s", (stamp,)).fetchone()
            assert row == ("paris", stamp, "out_of_range:humidity_pct", payload)
            assert missing_hours(db, "paris", [stamp]) == [stamp]
        finally:
            db.rollback()


def test_response_rejects_are_idempotent_per_station():
    with connect(Settings.from_env()) as db:
        with db.transaction(force_rollback=True):
            rejects = [(city, None, "invalid_units", {"hourly_units": {}}) for city in ("paris", "lyon")]
            for _ in range(2):
                store_station(db, [], rejects)
            rows = db.execute("SELECT station_id FROM rejects WHERE reason = %s AND payload = %s::jsonb "
                              "ORDER BY station_id", ("invalid_units", '{"hourly_units":{}}')).fetchall()
            assert rows == [("lyon",), ("paris",)]
