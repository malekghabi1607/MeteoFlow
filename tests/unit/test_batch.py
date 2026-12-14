import json
from datetime import date
from io import StringIO
from unittest.mock import Mock

from src.batch.__main__ import latest_complete
from src.batch.archive import normalize, write_jsonl
from src.common.open_meteo import VARIABLES


DAY = date(2024, 1, 1)


def record(times, humidity):
    return {
        "station_id": "paris",
        "response": {
            "utc_offset_seconds": 0, "hourly_units": VARIABLES,
            "hourly": {
                "time": times, "temperature_2m": [12] * len(times),
                "relative_humidity_2m": humidity, "wind_speed_10m": [None] * len(times),
            },
        },
    }


def test_normalization_and_jsonl(tmp_path):
    value = record(["2024-01-01T00:00", "2024-01-01T00:00", "2024-01-01T01:00", "invalid"],
                   [45, 50, 101, 55])
    path = tmp_path / "run.jsonl"
    write_jsonl(path, [value])
    restored = json.loads(path.read_text(encoding="utf-8"))
    assert restored == value
    valid, rejects = normalize(restored, DAY, DAY)
    measurement, = valid.values()
    assert measurement.observed_at.isoformat() == "2024-01-01T00:00:00+00:00"
    assert measurement.source == "archive"
    assert measurement.humidity_pct == 45
    assert measurement.wind_speed_kmh is None
    assert [reject[2] for reject in rejects] == [
        "duplicate_timestamp", "out_of_range:humidity_pct", "invalid_timestamp:observed_at",
    ]
    assert rejects[-1][1] is None


def test_bad_structure_and_units_retain_original_payload():
    value = record(["2024-01-01T00:00"], [])
    valid, rejects = normalize(value, DAY, DAY)
    assert not valid and rejects[0][2:] == ("misaligned_hourly_series", value["response"])
    value["response"]["hourly_units"] = {}
    assert normalize(value, DAY, DAY)[1][0][2] == "invalid_units"


def test_window_skips_incomplete_day(monkeypatch):
    full = record([f"2024-01-01T{hour:02}:00" for hour in range(24)], [50] * 24)
    call = Mock(side_effect=[[record([], [])], [full]])
    monkeypatch.setattr("src.batch.__main__.collect_all", call)
    assert latest_complete(None, None, [], date(2024, 1, 2), StringIO()) == DAY
    assert call.call_count == 2


def test_invalid_first_row_does_not_hide_valid_hour():
    valid, rejects = normalize(record(["2024-01-01T00:00"] * 2, [101, 55]), DAY, DAY)
    assert [m.humidity_pct for m in valid.values()] == [55]
    assert [r[2] for r in rejects] == ["out_of_range:humidity_pct"]
