import json
from collections.abc import Mapping
from datetime import UTC, datetime

from .config import MODES
from .models import Measurement, MeasurementEvent


STATION_IDS = frozenset({"paris", "lille", "lyon", "annecy", "geneve"})
LIMITS = {"temperature_c": (-90, 60), "humidity_pct": (0, 100), "wind_speed_kmh": (0, 400)}
EVENT_FIELDS = frozenset({
    "schema_version", "station_id", "observed_at", "source", "mode", "produced_at", *LIMITS,
})


class InvalidMeasurement(ValueError):
    """Motif de rejet exploitable par le lot et le consommateur."""


def _timestamp(value, name):
    try:
        if not isinstance(value, str) or "T" not in value:
            raise ValueError
        parsed = datetime.fromisoformat(value)
        if parsed.utcoffset() is None:
            raise ValueError
        return parsed.astimezone(UTC)
    except (ValueError, OverflowError):
        raise InvalidMeasurement(f"invalid_timestamp:{name}") from None


def validate_measurement(payload: Mapping, *, now: datetime | None = None) -> Measurement:
    if not isinstance(payload, Mapping):
        raise InvalidMeasurement("invalid_payload")
    for name in ("station_id", "observed_at", "source", *LIMITS):
        if name not in payload:
            raise InvalidMeasurement(f"missing_field:{name}")
    station = payload["station_id"]
    if not isinstance(station, str) or station not in STATION_IDS:
        raise InvalidMeasurement("unknown_station")
    source = payload["source"]
    if source not in ("archive", "current"):
        raise InvalidMeasurement("invalid_source")
    observed_at = _timestamp(payload["observed_at"], "observed_at")
    if observed_at > (now if now is not None else datetime.now(UTC)):
        raise InvalidMeasurement("future_timestamp:observed_at")
    values = {}
    for name, (lower, upper) in LIMITS.items():
        value = payload[name]
        if value is not None:
            if type(value) not in (int, float):
                raise InvalidMeasurement(f"invalid_number:{name}")
            if not lower <= value <= upper:
                raise InvalidMeasurement(f"out_of_range:{name}")
        values[name] = value
    if all(value is None for value in values.values()):
        raise InvalidMeasurement("missing_measurement_values")
    return Measurement(station, observed_at, source=source, **values)


def parse_event(data: str | bytes, *, key: str | None = None) -> MeasurementEvent:
    if data is None:
        raise InvalidMeasurement("missing_value")
    if isinstance(data, bytes):
        try:
            data = data.decode("utf-8")
        except UnicodeDecodeError:
            raise InvalidMeasurement("invalid_utf8") from None
    try:
        payload = json.loads(data)
    except (ValueError, RecursionError):
        raise InvalidMeasurement("invalid_json") from None
    if isinstance(payload, Mapping) and (extra := sorted(set(payload) - EVENT_FIELDS)):
        field = extra[0][:100].encode("unicode_escape").decode("ascii")
        raise InvalidMeasurement(f"unexpected_field:{field}")
    measurement = validate_measurement(payload)
    if type(payload.get("schema_version")) is not int or payload["schema_version"] != 1:
        raise InvalidMeasurement("unsupported_schema_version")
    mode = payload.get("mode")
    if not isinstance(mode, str) or mode not in MODES:
        raise InvalidMeasurement("invalid_mode")
    if key is not None and key != measurement.station_id:
        raise InvalidMeasurement("station_key_mismatch")
    return MeasurementEvent(measurement, mode, _timestamp(payload.get("produced_at"), "produced_at"))
