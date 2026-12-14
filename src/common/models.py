import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime


@dataclass(frozen=True)
class Measurement:
    station_id: str
    observed_at: datetime
    temperature_c: float | None
    humidity_pct: float | None
    wind_speed_kmh: float | None
    source: str

    def to_json(self) -> str:
        payload = asdict(self)
        payload["observed_at"] = utc_iso(self.observed_at)
        return json.dumps(payload, allow_nan=False)


def utc_iso(value: datetime) -> str:
    if value.utcoffset() is None:
        raise ValueError("Horodatage sans fuseau")
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class MeasurementEvent:
    measurement: Measurement
    mode: str
    produced_at: datetime
    schema_version: int = 1

    def to_json(self) -> str:
        payload = json.loads(self.measurement.to_json())
        payload.update(
            schema_version=self.schema_version, mode=self.mode, produced_at=utc_iso(self.produced_at)
        )
        return json.dumps(payload, allow_nan=False)
