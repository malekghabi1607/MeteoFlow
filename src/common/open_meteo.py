from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from time import sleep

import requests

from .config import Settings


VARIABLES = {
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "wind_speed_10m": "km/h",
}


class OpenMeteoError(RuntimeError):
    pass


class OpenMeteoClient:
    def __init__(self, settings: Settings, session: requests.Session, sleeper=sleep):
        self.settings = settings
        self.session = session
        self.sleeper = sleeper

    def archive(self, latitude: float, longitude: float, start: date, end: date, *, validate=True) -> dict:
        if start > end:
            raise ValueError("Période d'archive inversée")
        return self._get(self.settings.archive_url, latitude, longitude, "hourly", validate=validate,
                         start_date=start.isoformat(), end_date=end.isoformat())

    def current(self, latitude: float, longitude: float) -> dict:
        return self._get(self.settings.forecast_url, latitude, longitude, "current")

    def _get(self, url, latitude, longitude, section, *, validate=True, **extra):
        params = dict(
            latitude=latitude, longitude=longitude, timezone="GMT", timeformat="iso8601",
            temperature_unit="celsius", wind_speed_unit="kmh",
            **{section: ",".join(VARIABLES)}, **extra,
        )
        for attempt in range(self.settings.http_max_attempts):
            retry_after = None
            try:
                with self.session.get(
                    url, params=params,
                    timeout=(self.settings.http_connect_timeout, self.settings.http_read_timeout),
                ) as response:
                    status = response.status_code
                    if status == 429 or 500 <= status < 600:
                        reason = f"HTTP {status}"
                        retry_after = response.headers.get("Retry-After")
                    elif not 200 <= status < 300:
                        raise OpenMeteoError(f"Open-Meteo : HTTP {status}")
                    else:
                        try:
                            payload = response.json()
                        except ValueError:
                            raise OpenMeteoError("Open-Meteo : JSON invalide") from None
                        if validate:
                            _check_payload(payload, section)
                        return payload
            except (requests.Timeout, requests.ConnectionError) as error:
                reason = type(error).__name__
            except requests.RequestException as error:
                raise OpenMeteoError(f"Open-Meteo : {type(error).__name__}") from None
            if attempt + 1 == self.settings.http_max_attempts:
                raise OpenMeteoError(f"Open-Meteo : tentatives épuisées ({reason})")
            delay = min(self.settings.http_max_backoff_seconds,
                        self.settings.http_backoff_seconds * 2 ** attempt)
            retry_delay = _retry_seconds(retry_after)
            if retry_delay > self.settings.http_max_backoff_seconds:
                raise OpenMeteoError("Open-Meteo : Retry-After dépasse le délai maximal")
            self.sleeper(max(delay, retry_delay))


def _retry_seconds(header):
    if not header:
        return 0
    try:
        if header.isdecimal():
            return int(header)
        retry_at = parsedate_to_datetime(header)
        return max(0, (retry_at - datetime.now(UTC)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return 0


def _check_payload(payload, section):
    if (not isinstance(payload, dict) or type(payload.get("utc_offset_seconds")) is not int
            or payload["utc_offset_seconds"] != 0):
        raise OpenMeteoError("Open-Meteo : décalage UTC invalide")
    values = payload.get(section)
    units = payload.get(f"{section}_units")
    if not isinstance(values, dict) or not isinstance(units, dict):
        raise OpenMeteoError(f"Open-Meteo : section {section} ou unités absentes")
    if any(units.get(name) != unit for name, unit in VARIABLES.items()):
        raise OpenMeteoError("Open-Meteo : unités inattendues")
    times = values.get("time")
    if section == "hourly":
        if not isinstance(times, list) or not times or not all(_iso_time(t) for t in times):
            raise OpenMeteoError("Open-Meteo : série horaire sans dates valides")
        for name in VARIABLES:
            series = values.get(name)
            if not isinstance(series, list) or len(series) != len(times):
                raise OpenMeteoError(f"Open-Meteo : série non alignée ({name})")
    elif not _iso_time(times) or any(
        name not in values or (values[name] is not None and type(values[name]) not in (int, float))
        for name in VARIABLES
    ):
        raise OpenMeteoError("Open-Meteo : conditions actuelles incomplètes")


def _iso_time(value):
    if not isinstance(value, str) or "T" not in value:
        return False
    try:
        offset = datetime.fromisoformat(value).utcoffset()
        return offset is None or offset.total_seconds() == 0
    except ValueError:
        return False
