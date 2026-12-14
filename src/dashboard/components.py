"""Accès aux données pour Streamlit (cache, erreurs) et composants visuels réutilisables."""
from dataclasses import replace
from datetime import UTC, date, datetime

import pandas as pd
import psycopg
import streamlit as st
from redis.exceptions import RedisError

from src.common.config import Settings
from src.dashboard import data_postgres, data_redis
from src.storage.postgres import connect
from src.storage.redis_client import connect as connect_redis


MODES = {"replay": "rejeu (replay)", "live": "live (collecte Open-Meteo)", "test": "test (synthétique)"}
AUTO_REFRESH_SECONDS = 2
HISTORY_CACHE_SECONDS = 60
UNAVAILABLE = "indisponible"


class SourceUnavailable(RuntimeError):
    """PostgreSQL ou Redis injoignable ; le message est destiné à l'utilisateur."""


# ------------------------------------------------------------------ ressources
@st.cache_resource(show_spinner=False)
def settings() -> Settings:
    return Settings.from_env()


@st.cache_resource(show_spinner=False)
def redis_client():
    # Client unique avec pool de connexions interne : aucune connexion accumulée par actualisation.
    # Délai court : une panne Redis ne fige pas l'interface plus de 2 s.
    current = settings()
    return connect_redis(replace(current, redis_timeout_seconds=min(current.redis_timeout_seconds, 2)))


def _postgres(function, *args):
    try:
        with connect(settings()) as connection:
            connection.read_only = True
            return function(connection, *args)
    except psycopg.Error as error:
        raise SourceUnavailable(f"PostgreSQL indisponible ({type(error).__name__}).") from None


def current_indicators() -> dict:
    try:
        return data_redis.read_current(redis_client(), settings().redis_key_prefix)
    except RedisError as error:
        raise SourceUnavailable(f"Redis indisponible ({type(error).__name__}).") from None


@st.cache_data(ttl=HISTORY_CACHE_SECONDS, show_spinner="Lecture de PostgreSQL…")
def history(stations: tuple, start: date, end: date, source: str | None) -> pd.DataFrame:
    return _postgres(data_postgres.fetch_history, list(stations), start, end, source)


@st.cache_data(ttl=HISTORY_CACHE_SECONDS, show_spinner="Lecture de PostgreSQL…")
def comparison(stations: tuple, start: date, end: date, source: str | None, variable: str) -> pd.DataFrame:
    return _postgres(data_postgres.compare_stations, list(stations), start, end, source, variable)


@st.cache_data(ttl=HISTORY_CACHE_SECONDS, show_spinner=False)
def date_bounds():
    return _postgres(data_postgres.date_bounds)


@st.cache_data(ttl=10, show_spinner=False)
def postgres_status() -> tuple[bool, str]:
    try:
        _postgres(lambda connection: connection.execute("SELECT 1").fetchone())
        return True, "connecté"
    except SourceUnavailable as error:
        return False, str(error)


def redis_status() -> tuple[bool, str]:
    try:
        redis_client().ping()
        return True, "connecté"
    except RedisError as error:
        return False, f"Redis indisponible ({type(error).__name__})."


# ---------------------------------------------------------------- formatage
def fmt(value, unit: str = "", digits: int = 1) -> str:
    if value is None:
        return UNAVAILABLE
    text = f"{value:,.{digits}f}".replace(",", " ").replace(".", ",")
    return f"{text} {unit}".strip()


def fmt_count(value) -> str:
    return UNAVAILABLE if value is None else f"{value:,}".replace(",", " ")


def fmt_time(value: datetime | None, *, seconds: bool = False) -> str:
    pattern = "%d/%m/%Y %H:%M:%S UTC" if seconds else "%d/%m/%Y %H:%M UTC"
    return UNAVAILABLE if value is None else value.astimezone(UTC).strftime(pattern)


# ------------------------------------------------------------------ composants
def page_header(title: str, caption: str) -> None:
    st.header(title, divider="blue")
    st.caption(caption)


def auto_refresh_interval():
    return AUTO_REFRESH_SECONDS if st.session_state.get("auto_refresh", True) else None


def live(render) -> None:
    """Exécute render dans un fragment actualisé toutes les 2 s : seul ce bloc est recalculé,
    les filtres et la page courante sont conservés."""
    st.fragment(run_every=auto_refresh_interval())(render)()


def status_bar() -> None:
    mode = settings().app_mode
    pg_ok, pg_text = postgres_status()
    redis_ok, redis_text = redis_status()
    data = None
    if redis_ok:
        try:
            data = current_indicators()
        except SourceUnavailable:
            data = None
    with st.container(border=True):
        columns = st.columns(5)
        columns[0].markdown(f"**Mode**  \n{MODES.get(mode, mode)}")
        columns[1].markdown(f"**PostgreSQL**  \n{'🟢' if pg_ok else '🔴'} {pg_text}")
        columns[2].markdown(f"**Redis**  \n{'🟢' if redis_ok else '🔴'} {redis_text}")
        columns[3].markdown(f"**Indicateurs Redis mis à jour**  \n{fmt_time(data['updated_at'], seconds=True) if data else UNAVAILABLE}")
        columns[4].markdown(f"**Interface actualisée**  \n{datetime.now(UTC).strftime('%H:%M:%S UTC')}")
        latest = fmt_time(data["latest_observed_at"]) if data else UNAVAILABLE
        st.caption(f"Horodatage météorologique de la mesure la plus récente : {latest}. "
                   "La mise à jour de Redis indique la fraîcheur technique ; l'horodatage météorologique "
                   "indique l'instant réellement mesuré.")


def replay_notice() -> None:
    if settings().app_mode == "replay":
        st.info("Mode rejeu : les mesures affichées sont des données historiques réelles (Open-Meteo Archive) "
                f"rejouées en temps accéléré (intervalle configuré de {settings().replay_interval_seconds} s). "
                "Elles ne représentent pas la météo actuelle.", icon=":material/history:")


def sidebar() -> None:
    with st.sidebar:
        st.toggle("Actualisation automatique (2 s)", value=True, key="auto_refresh",
                  help="Actualise uniquement les indicateurs Redis et l'état des connexions.")
        if st.button("Actualiser maintenant", icon=":material/refresh:", width="stretch"):
            st.cache_data.clear()
            st.rerun()
        st.caption(f"Historique PostgreSQL mis en cache {HISTORY_CACHE_SECONDS} s.")


def footer() -> None:
    with st.sidebar:
        st.divider()
        st.caption("GHABI Malek — Master 1 IASI  \nDonnées météo : [Open-Meteo.com](https://open-meteo.com/), "
                   "licence CC BY 4.0")


FILTER_KEYS = [f"{page}_{name}" for page in ("history", "compare")
               for name in ("stations", "start", "end", "variable", "source")]


def keep_filters() -> None:
    """Réaffecte les filtres à chaque exécution : Streamlit ne les efface pas lors d'un changement de page."""
    for key in FILTER_KEYS:
        if key in st.session_state:
            st.session_state[key] = st.session_state[key]


def period_filters(page: str, *, with_variable: bool = True) -> dict | None:
    """Filtres villes, période, variable et source ; None si PostgreSQL ne fournit pas de période."""
    pg_ok, pg_text = postgres_status()
    if not pg_ok:
        st.warning(f"{pg_text} Les résultats éventuellement affichés proviennent du cache "
                   f"(au plus {HISTORY_CACHE_SECONDS} s) et ne sont plus actualisés.", icon=":material/cloud_off:")
    try:
        bounds = date_bounds()
    except SourceUnavailable as error:
        show_unavailable(error)
        return None
    if bounds is None:
        st.info("PostgreSQL ne contient encore aucune mesure.")
        return None
    defaults = {"stations": list(data_redis.STATIONS), "start": bounds[0], "end": bounds[1],
                "variable": "temperature_c", "source": next(iter(data_postgres.SOURCES))}
    for name, value in defaults.items():
        st.session_state.setdefault(f"{page}_{name}", value)
    with st.container(border=True):
        top = st.columns([3, 1.2, 1.2])
        top[0].multiselect("Villes", list(data_redis.STATIONS), format_func=data_redis.STATIONS.get,
                           key=f"{page}_stations", placeholder="Choisir une ou plusieurs villes")
        top[1].date_input("Date de début (UTC)", key=f"{page}_start", format="DD/MM/YYYY")
        top[2].date_input("Date de fin (UTC, incluse)", key=f"{page}_end", format="DD/MM/YYYY")
        bottom = st.columns(2)
        if with_variable:
            bottom[0].selectbox("Variable", list(data_postgres.VARIABLES), key=f"{page}_variable",
                                format_func=lambda v: "{} ({})".format(*data_postgres.VARIABLES[v]))
        bottom[1].selectbox("Source", list(data_postgres.SOURCES), key=f"{page}_source")
        st.caption(f"Mesures disponibles du {bounds[0]:%d/%m/%Y} au {bounds[1]:%d/%m/%Y} (UTC).")
    state = st.session_state
    return {"stations": tuple(state[f"{page}_stations"]), "start": state[f"{page}_start"],
            "end": state[f"{page}_end"], "variable": state[f"{page}_variable"],
            "source": data_postgres.SOURCES[state[f"{page}_source"]]}


def show_unavailable(error: Exception) -> None:
    st.error(f"{error} Les autres vues restent disponibles.", icon=":material/error:")
