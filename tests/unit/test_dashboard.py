"""Tableau de bord : couches de lecture et pages Streamlit (AppTest), sans base réelle."""
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from src.dashboard import components, data_postgres, data_redis
from src.dashboard.views import history as history_view


APP = str(Path(__file__).resolve().parents[2] / "src" / "dashboard" / "app.py")
T0 = datetime(2026, 12, 13, 10, tzinfo=UTC)


# ------------------------------------------------------------- couche Redis
class FakePipeline:
    def __init__(self, data):
        self.data, self.calls = data, []

    def hgetall(self, key):
        self.calls.append(dict(self.data.get(key, {})))

    def zrevrange(self, key, start, end, withscores):
        items = sorted(self.data.get(key, {}).items(), key=lambda item: -item[1])
        self.calls.append(items)

    def execute(self):
        return self.calls


class FakeRedis:
    def __init__(self, data):
        self.data = data

    def pipeline(self, transaction):
        assert transaction is True
        return FakePipeline(self.data)


def redis_data(prefix="meteo"):
    data = {
        f"{prefix}:meta": {"version": "10", "updated_at": "2026-12-14T12:00:00Z", "rebuilt_at": "2026-12-14T11:00:00Z"},
        f"{prefix}:stats:global": {"measurement_count": "3840", "average_latest_temperature_c": "6.48"},
        f"{prefix}:ranking:temp": {"lyon": 8.4, "paris": 8.1},
    }
    for station, temperature in (("paris", "8.1"), ("lyon", "8.4")):
        data[f"{prefix}:latest:{station}"] = {
            "observed_at": "2026-12-13T23:00:00Z", "source": "archive", "temperature_c": temperature,
            "humidity_pct": "", "wind_speed_kmh": "12.5", "name": station.title()}
        data[f"{prefix}:stats:{station}"] = {"measurement_count": "768"}
    return data


def test_read_current_keeps_missing_values_as_none():
    current = data_redis.read_current(FakeRedis(redis_data()), "meteo")
    assert current["total_count"] == 3840 and current["average_latest_temperature_c"] == 6.48
    assert current["tracked_stations"] == 2 and current["stations_with_measurements"] == 2
    assert [r[0] for r in current["ranking"]] == ["lyon", "paris"]
    paris = current["stations"][0]
    assert paris["humidity_pct"] is None and paris["wind_speed_kmh"] == 12.5
    assert current["stations"][1]["temperature_c"] is None  # lille : aucune clé, jamais zéro
    assert current["latest_observed_at"] == datetime(2026, 12, 13, 23, tzinfo=UTC)


def test_read_current_on_empty_redis():
    current = data_redis.read_current(FakeRedis({}), "meteo")
    assert current["available"] is False and current["total_count"] is None
    assert current["average_latest_temperature_c"] is None and current["latest_observed_at"] is None


# -------------------------------------------------------- couche PostgreSQL
class FakeCursor(list):
    def fetchone(self):
        return self[0]

    def fetchall(self):
        return list(self)


class FakeConnection:
    def __init__(self, rows):
        self.rows, self.queries = rows, []

    def execute(self, query, params=None):
        self.queries.append((query, params))
        return FakeCursor(self.rows)


def test_period_bounds_include_end_day_and_reject_invalid_filters():
    lower, upper = data_postgres.period_bounds(date(2026, 12, 1), date(2026, 12, 1))
    assert (lower, upper) == (datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 2, tzinfo=UTC))
    with pytest.raises(data_postgres.InvalidFilter, match="début"):
        data_postgres.period_bounds(date(2026, 12, 2), date(2026, 12, 1))
    with pytest.raises(data_postgres.InvalidFilter):
        data_postgres.period_bounds(None, date(2026, 12, 1))
    for args in (([],), (["rome"],), (["paris"], "pression"), (["paris"], None, "replay")):
        with pytest.raises(data_postgres.InvalidFilter):
            data_postgres.check_filters(*args)


def test_fetch_history_is_parameterized_and_typed():
    rows = [(T0, "paris", "archive", 5.5, None, 10.0), (T0, "paris", "current", 5.7, 80.0, 11.0)]
    connection = FakeConnection(rows)
    frame = data_postgres.fetch_history(connection, ["paris"], date(2026, 12, 13), date(2026, 12, 13), None)
    query, params = connection.queries[0]
    assert "%s" in query and "paris" not in query  # aucune valeur concaténée dans le SQL
    assert params == (["paris"], datetime(2026, 12, 13, tzinfo=UTC), datetime(2026, 12, 14, tzinfo=UTC), None, None)
    assert str(frame["observed_at"].dt.tz) == "UTC" and frame["humidity_pct"].isna().iloc[0]
    stats = data_postgres.summarize(frame, "humidity_pct")
    assert stats == {"rows": 2, "values": 1, "minimum": 80.0, "maximum": 80.0, "average": 80.0}


def test_summarize_empty_period():
    empty = pd.DataFrame(columns=data_postgres.HISTORY_COLUMNS)
    assert data_postgres.summarize(empty, "temperature_c") == {
        "rows": 0, "values": 0, "minimum": None, "maximum": None, "average": None}


def test_compare_stations_keeps_stations_without_measurements():
    connection = FakeConnection([("paris", 24, 23, 1.0, 9.0, 4.56)])
    frame = data_postgres.compare_stations(connection, ["paris", "lyon"], date(2026, 12, 1), date(2026, 12, 2),
                                           "archive", "temperature_c")
    records = frame.to_dict("records")
    assert records[0] == {"station_id": "paris", "Ville": "Paris", "Mesures": 24, "Valeurs disponibles": 23,
                          "Minimum": 1.0, "Moyenne": 4.56, "Maximum": 9.0}
    lyon = frame.iloc[1]
    assert (lyon["Mesures"], lyon["Valeurs disponibles"]) == (0, 0)
    assert lyon[["Minimum", "Moyenne", "Maximum"]].isna().all()  # absence, jamais zéro
    with pytest.raises(data_postgres.InvalidFilter):
        data_postgres.compare_stations(connection, ["paris"], date(2026, 12, 1), date(2026, 12, 2), None,
                                       "temperature_c; DROP TABLE measurements")


def test_mixed_sources_are_separate_series():
    frame = pd.DataFrame({
        "observed_at": pd.to_datetime([T0, T0], utc=True), "station_id": ["paris", "paris"],
        "source": ["archive", "current"], "temperature_c": [5.5, 5.7]})
    chart, mixed = history_view.series_frame(frame, "temperature_c")
    assert mixed and sorted(chart.columns) == ["Paris — archive, horaire", "Paris — current, 15 min"]


def test_formatting_never_turns_missing_values_into_zero():
    assert components.fmt(None, "°C") == "indisponible"
    assert components.fmt(0.0, "°C") == "0,0 °C"
    assert components.fmt_count(None) == "indisponible"


# --------------------------------------------------------- pages (AppTest)
HISTORY = pd.DataFrame({
    "observed_at": pd.to_datetime([T0, T0, T0], utc=True), "station_id": ["paris", "lyon", "paris"],
    "source": ["archive", "archive", "current"], "temperature_c": [5.5, 8.4, None],
    "humidity_pct": [80.0, 70.0, 75.0], "wind_speed_kmh": [10.0, 4.0, 9.0]})


class Sources:
    """Remplace les accès réels ; chaque attribut peut simuler une panne."""

    def __init__(self, monkeypatch, *, redis_down=False, postgres_down=False, current=None):
        self.history_calls = []
        self.current = current or data_redis.read_current(FakeRedis(redis_data()), "meteo")
        self.redis_down, self.postgres_down = redis_down, postgres_down
        monkeypatch.setattr(components, "settings", lambda: SimpleNamespace(app_mode="replay", replay_interval_seconds=7))
        monkeypatch.setattr(components, "current_indicators", self.indicators)
        monkeypatch.setattr(components, "redis_status",
                            lambda: (False, "Redis indisponible.") if self.redis_down else (True, "connecté"))
        monkeypatch.setattr(components, "postgres_status",
                            lambda: (False, "PostgreSQL indisponible.") if self.postgres_down else (True, "connecté"))
        monkeypatch.setattr(components, "date_bounds", self.bounds)
        monkeypatch.setattr(components, "history", self.history)
        monkeypatch.setattr(components, "comparison", self.comparison)

    def indicators(self):
        if self.redis_down:
            raise components.SourceUnavailable("Redis indisponible (ConnectionError).")
        return self.current

    def _pg(self):
        if self.postgres_down:
            raise components.SourceUnavailable("PostgreSQL indisponible (OperationalError).")

    def bounds(self):
        self._pg()
        return date(2026, 12, 1), date(2026, 12, 14)

    def history(self, stations, start, end, source):
        self._pg()
        self.history_calls.append((stations, start, end, source))
        data_postgres.check_filters(stations, source=source)
        data_postgres.period_bounds(start, end)
        frame = HISTORY[HISTORY["station_id"].isin(stations)]
        if source:
            frame = frame[frame["source"] == source]
        return frame[(frame["observed_at"].dt.date >= start) & (frame["observed_at"].dt.date <= end)]

    def comparison(self, stations, start, end, source, variable):
        self._pg()
        data_postgres.check_filters(stations, variable, source)
        data_postgres.period_bounds(start, end)
        frame = self.history(stations, start, end, source)
        records = []
        for station in stations:
            values = frame.loc[frame["station_id"] == station, variable]
            records.append({"station_id": station, "Ville": data_redis.STATIONS[station],
                            "Mesures": int((frame["station_id"] == station).sum()),
                            "Valeurs disponibles": int(values.count()),
                            "Minimum": values.min() if values.count() else None,
                            "Moyenne": values.mean() if values.count() else None,
                            "Maximum": values.max() if values.count() else None})
        return pd.DataFrame(records)


def app():
    return AppTest.from_file(APP, default_timeout=30).run()


def texts(at, kind):
    return [element.value for element in getattr(at, kind)]


def test_current_page_shows_redis_indicators_and_replay_notice(monkeypatch):
    Sources(monkeypatch)
    at = app()
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Mesures distinctes"] == "3 840"
    assert metrics["Moyenne des températures"] == "6,48 °C"
    assert metrics["Villes suivies"] == "2 / 5" and metrics["Villes disposant de mesures"] == "2 / 5"
    assert any("Mode rejeu" in text and "7 s" in text and "pas la météo actuelle" in text for text in texts(at, "info"))
    table = at.dataframe[0].value
    assert table.loc[table["Ville"] == "Lille", "Température"].item() == "indisponible"
    assert table.loc[table["Ville"] == "Paris", "Humidité"].item() == "indisponible"
    assert [b.label for b in at.button] == ["Actualiser maintenant"]  # lecture seule
    assert any("GHABI Malek — Master 1 IASI" in c.value for c in at.sidebar.caption)


def test_redis_outage_keeps_postgres_views(monkeypatch):
    Sources(monkeypatch, redis_down=True)
    at = app()
    assert not at.exception and any("Redis indisponible" in e for e in texts(at, "error"))
    at.switch_page("views/history.py").run()
    assert not at.exception
    assert {m.label: m.value for m in at.metric}["Mesures"] == "3"


def test_postgres_outage_keeps_redis_view_with_warning(monkeypatch):
    Sources(monkeypatch, postgres_down=True)
    at = app()
    assert not at.exception and {m.label: m.value for m in at.metric}["Mesures distinctes"] == "3 840"
    at.switch_page("views/history.py").run()
    assert any("PostgreSQL indisponible" in e for e in texts(at, "error"))
    assert any("proviennent du cache" in w for w in texts(at, "warning"))
    at.switch_page("views/comparison.py").run()
    errors = texts(at, "error")
    assert any("PostgreSQL indisponible" in e for e in errors) and not any("Redis" in e for e in errors)
    assert at.get("vega_lite_chart")  # partie A toujours affichée


def test_history_filters_statistics_and_mixed_frequencies(monkeypatch):
    sources = Sources(monkeypatch)
    at = app().switch_page("views/history.py").run()
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Mesures"] == "3" and metrics["Valeurs de température"] == "2"
    assert metrics["Minimum"] == "5,5 °C" and metrics["Maximum"] == "8,4 °C" and metrics["Moyenne"] == "6,95 °C"
    assert any("deux fréquences" in w for w in texts(at, "warning"))
    at.selectbox(key="history_source").select("current — 15 min (collecte live)").run()
    assert sources.history_calls[-1][3] == "current"
    assert not any("deux fréquences" in w for w in texts(at, "warning"))
    assert {m.label: m.value for m in at.metric}["Minimum"] == "indisponible"


def test_history_invalid_and_empty_filters(monkeypatch):
    Sources(monkeypatch)
    at = app().switch_page("views/history.py").run()
    at.multiselect(key="history_stations").set_value([]).run()
    assert any("au moins une ville" in w for w in texts(at, "warning"))
    at.multiselect(key="history_stations").set_value(["paris"]).run()
    at.date_input(key="history_start").set_value(date(2026, 12, 14)).run()
    at.date_input(key="history_end").set_value(date(2026, 12, 2)).run()
    assert any("date de début" in w for w in texts(at, "warning"))
    at.date_input(key="history_start").set_value(date(2026, 12, 1))
    at.date_input(key="history_end").set_value(date(2026, 12, 2)).run()
    assert any("Aucune mesure" in i for i in texts(at, "info")) and not at.exception


def test_filters_survive_reruns_and_navigation(monkeypatch):
    Sources(monkeypatch)
    at = app().switch_page("views/history.py").run()
    at.multiselect(key="history_stations").set_value(["lyon"]).run()
    at.selectbox(key="history_variable").select("wind_speed_kmh").run()
    at.run()  # actualisation
    at.switch_page("views/current.py").run()
    at.switch_page("views/history.py").run()
    assert at.multiselect(key="history_stations").value == ["lyon"]
    assert at.selectbox(key="history_variable").value == "wind_speed_kmh"
    assert {m.label: m.value for m in at.metric}["Maximum"] == "4,0 km/h"


def test_auto_refresh_toggle_and_manual_refresh(monkeypatch):
    Sources(monkeypatch)
    at = app()
    assert at.toggle(key="auto_refresh").value is True
    at.toggle(key="auto_refresh").set_value(False).run()
    assert at.toggle(key="auto_refresh").value is False and not at.exception
    at.button[0].click().run()
    assert not at.exception and at.toggle(key="auto_refresh").value is False


def test_comparison_page(monkeypatch):
    Sources(monkeypatch)
    at = app().switch_page("views/comparison.py").run()
    assert not at.exception
    assert len(at.get("vega_lite_chart")) == 4  # température et vent (humidité indisponible) + min/moy/max + mesures
    summary = at.dataframe[0].value
    assert list(summary["Ville"]) == list(data_redis.STATIONS.values())
    assert summary.loc[summary["Ville"] == "Lille", "Moyenne"].item() == "indisponible"
    assert any("mesures disponibles" in c.value for c in at.caption)


def test_uninitialised_redis_shows_waiting_state(monkeypatch):
    Sources(monkeypatch, current=data_redis.read_current(FakeRedis({}), "meteo"))
    at = app()
    assert not at.exception and any("pas encore initialisés" in w for w in texts(at, "warning"))


def test_streamlit_server_starts_and_serves_health(tmp_path):
    import socket
    import subprocess
    import sys
    import time
    import urllib.request

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    server = subprocess.Popen(
        [sys.executable, "-m", "streamlit", "run", APP, f"--server.port={port}", "--server.address=127.0.0.1",
         "--server.headless=true", "--browser.gatherUsageStats=false"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env={"HOME": str(tmp_path), "PATH": "/usr/local/bin"})
    try:
        deadline = time.monotonic() + 30
        while True:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/_stcore/health", timeout=2) as response:
                    assert response.read() == b"ok"
                    break
            except OSError:
                assert time.monotonic() < deadline and server.poll() is None, "Streamlit n'a pas démarré"
                time.sleep(0.5)
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as response:
            assert response.status == 200 and b"<html" in response.read().lower()
    finally:
        server.terminate()
        server.wait(timeout=10)
