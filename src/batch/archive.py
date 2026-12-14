import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

from src.common.open_meteo import VARIABLES, _iso_time
from src.common.validation import InvalidMeasurement, validate_measurement


FIELDS = ("temperature_c", "humidity_pct", "wind_speed_kmh")


def hours(start: date, end: date):
    midnight = datetime.combine(start, datetime.min.time(), UTC)
    return [midnight + timedelta(hours=index) for index in range(24 * ((end - start).days + 1))]


def write_jsonl(path: Path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n", dir=path.parent, delete=False) as handle:
        temporary = Path(handle.name)
        try:
            for record in records:
                handle.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
        except BaseException:
            handle.close()
            temporary.unlink(missing_ok=True)
            raise
    try:
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def collect(client, station, start, end, raw, archive_url):
    response = client.archive(station["latitude"], station["longitude"], start, end, validate=False)
    record = {
        "station_id": station["station_id"],
        "source": "archive",
        "fetched_at": datetime.now(UTC).isoformat(),
        "request": {
            "url": archive_url, "latitude": station["latitude"], "longitude": station["longitude"],
            "start_date": start.isoformat(), "end_date": end.isoformat(), "timezone": "GMT",
            "timeformat": "iso8601", "temperature_unit": "celsius", "wind_speed_unit": "kmh",
            "hourly": ",".join(VARIABLES),
        },
        "response": response,
    }
    raw.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
    raw.flush()
    return record


def normalize(record, start, end):
    response = record["response"]
    station = record["station_id"]
    if not isinstance(response, dict) or type(response.get("utc_offset_seconds")) is not int or response["utc_offset_seconds"] != 0:
        return {}, [(station, None, "invalid_utc_offset", response)]
    units = response.get("hourly_units")
    if not isinstance(units, dict) or any(units.get(name) != unit for name, unit in VARIABLES.items()):
        return {}, [(station, None, "invalid_units", response)]
    hourly = response.get("hourly")
    if not isinstance(hourly, dict) or not isinstance(hourly.get("time"), list):
        return {}, [(station, None, "missing_hourly_series", response)]
    if any(not isinstance(hourly.get(name), list) or len(hourly[name]) != len(hourly["time"])
           for name in VARIABLES):
        return {}, [(station, None, "misaligned_hourly_series", response)]
    expected = set(hours(start, end))
    measures = {}
    rejects = []
    seen = set()
    for index, value in enumerate(hourly["time"]):
        payload = {
            "station_id": station, "observed_at": value, "source": "archive",
            **{field: hourly[name][index] for field, name in zip(FIELDS, VARIABLES, strict=True)},
        }
        if not _iso_time(value):
            rejects.append((station, None, "invalid_timestamp:observed_at", payload))
            continue
        stamp = datetime.fromisoformat(value).replace(tzinfo=UTC)
        if stamp not in expected:
            continue
        payload["observed_at"] = stamp.isoformat()
        if stamp in seen:
            rejects.append((record["station_id"], stamp, "duplicate_timestamp", payload))
            continue
        seen.add(stamp)
        try:
            measure = validate_measurement(payload)
        except InvalidMeasurement as error:
            rejects.append((record["station_id"], stamp, str(error), payload))
        else:
            measures[stamp] = measure
    return measures, rejects
