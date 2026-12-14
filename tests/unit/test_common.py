import json
from contextlib import nullcontext
from datetime import UTC, datetime
from unittest.mock import Mock

import pytest
import requests

from src.common.config import Settings
from src.common.models import MeasurementEvent
from src.common.open_meteo import OpenMeteoClient, OpenMeteoError, VARIABLES
from src.common.validation import InvalidMeasurement, parse_event, validate_measurement


@pytest.fixture
def payload():
    return {
        "station_id": "paris", "source": "archive", "observed_at": "2024-01-01T10:00:00+01:00",
        "temperature_c": 0, "humidity_pct": None, "wind_speed_kmh": 7,
    }


def test_utc_and_event_roundtrip(payload):
    measurement = validate_measurement(payload)
    assert measurement.observed_at.isoformat() == "2024-01-01T09:00:00+00:00"
    event = MeasurementEvent(measurement, "replay", datetime(2024, 1, 2, tzinfo=UTC))
    assert parse_event(event.to_json(), key="paris") == event
    with pytest.raises(InvalidMeasurement, match="station_key_mismatch"):
        parse_event(event.to_json(), key="lille")
    invalid = json.loads(event.to_json()) | {"schema_version": True}
    with pytest.raises(InvalidMeasurement, match="unsupported_schema_version"):
        parse_event(json.dumps(invalid))


@pytest.mark.parametrize(("field", "value", "reason"), [
    ("station_id", "rome", "unknown_station"),
    ("source", "replay", "invalid_source"),
    ("observed_at", "2024-01-01T00:00:00", "invalid_timestamp"),
    ("observed_at", "2099-01-01T00:00:00Z", "future_timestamp"),
    ("temperature_c", True, "invalid_number"),
    ("humidity_pct", float("nan"), "out_of_range"),
    ("humidity_pct", 101, "out_of_range"),
    ("wind_speed_kmh", float("inf"), "out_of_range"),
    ("wind_speed_kmh", -1, "out_of_range"),
])
def test_invalid_measurement(payload, field, value, reason):
    with pytest.raises(InvalidMeasurement, match=reason):
        validate_measurement(payload | {field: value})


def test_missing_values(payload):
    with pytest.raises(InvalidMeasurement, match="missing_field"):
        validate_measurement({key: value for key, value in payload.items() if key != "humidity_pct"})
    with pytest.raises(InvalidMeasurement, match="missing_measurement_values"):
        validate_measurement(payload | {"temperature_c": None, "wind_speed_kmh": None})


def test_settings_hide_secret_and_refuse_unknown_mode(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "fictitious-test-value")
    monkeypatch.setenv("APP_MODE", "replay")
    assert "fictitious-test-value" not in repr(Settings.from_env())
    monkeypatch.setenv("APP_MODE", "unknown")
    with pytest.raises(ValueError, match="APP_MODE"):
        Settings.from_env()


@pytest.fixture
def http_client(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "fictitious-test-value")
    session = Mock()
    sleeper = Mock()
    return OpenMeteoClient(Settings.from_env(), session, sleeper), session, sleeper


def response(status, data=None, headers=None):
    mock = Mock(status_code=status, headers=headers or {})
    mock.json.return_value = data
    return mock


def test_http_retry_and_units(http_client):
    client, session, sleeper = http_client
    data = {"utc_offset_seconds": 0, "current_units": VARIABLES,
            "current": {"time": "2024-01-01T00:00", **dict.fromkeys(VARIABLES, 10)}}
    session.get.side_effect = [
        requests.Timeout(), nullcontext(response(429, headers={"Retry-After": "3"})),
        nullcontext(response(200, data)),
    ]
    assert client.current(48.85, 2.35) == data
    assert [call.args[0] for call in sleeper.call_args_list] == [1, 3]
    assert session.get.call_args.kwargs["params"]["timezone"] == "GMT"


@pytest.mark.parametrize("status", [400, 503])
def test_http_permanent_and_exhausted(http_client, status):
    client, session, _ = http_client
    session.get.return_value = nullcontext(response(status))
    with pytest.raises(OpenMeteoError, match=f"HTTP {status}"):
        client.current(48.85, 2.35)
    assert session.get.call_count == (1 if status == 400 else client.settings.http_max_attempts)
