"""Page 2 — Historique : mesures stockées dans PostgreSQL, filtrées et paramétrées."""
import pandas as pd
import streamlit as st

from src.dashboard import components as ui
from src.dashboard.data_postgres import SOURCE_LABELS, VARIABLES, InvalidFilter, summarize
from src.dashboard.data_redis import STATIONS


def series_frame(frame: pd.DataFrame, variable: str) -> tuple[pd.DataFrame, bool]:
    """Une série par ville, et par source si les deux fréquences sont présentes : jamais mélangées."""
    mixed = frame["source"].nunique() > 1
    names = frame["station_id"].map(STATIONS)
    label = names + " — " + frame["source"].map(SOURCE_LABELS) if mixed else names
    chart = (frame.assign(Série=label, Horodatage=frame["observed_at"].dt.tz_localize(None))
             .pivot(index="Horodatage", columns="Série", values=variable))
    return chart, mixed


def table(frame: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "Horodatage (UTC)": frame["observed_at"].dt.tz_localize(None),
        "Ville": frame["station_id"].map(STATIONS),
        "Source": frame["source"].map(SOURCE_LABELS),
        **{f"{label} ({unit})": frame[column] for column, (label, unit) in VARIABLES.items()},
    })


def render() -> None:
    ui.page_header("Historique", "Mesures stockées dans PostgreSQL, filtrées par ville, période, variable et source.")
    filters = ui.period_filters("history")
    if filters is None:
        return
    try:
        frame = ui.history(filters["stations"], filters["start"], filters["end"], filters["source"])
    except InvalidFilter as error:
        st.warning(str(error), icon=":material/filter_alt_off:")
        return
    except ui.SourceUnavailable as error:
        ui.show_unavailable(error)
        return
    if frame.empty:
        st.info("Aucune mesure pour ces filtres sur cette période.", icon=":material/search_off:")
        return

    variable = filters["variable"]
    label, unit = VARIABLES[variable]
    stats = summarize(frame, variable)
    columns = st.columns(5)
    columns[0].metric("Mesures", ui.fmt_count(stats["rows"]), border=True)
    columns[1].metric(f"Valeurs de {label.lower()}", ui.fmt_count(stats["values"]), border=True)
    columns[2].metric("Minimum", ui.fmt(stats["minimum"], unit), border=True)
    columns[3].metric("Moyenne", ui.fmt(stats["average"], unit, 2), border=True)
    columns[4].metric("Maximum", ui.fmt(stats["maximum"], unit), border=True)
    st.caption("Statistiques calculées sur les valeurs disponibles uniquement ; une valeur absente n'est pas comptée.")

    chart, mixed = series_frame(frame, variable)
    st.subheader(f"{label} ({unit}) par ville")
    if mixed:
        st.warning("La sélection contient deux fréquences : archive (horaire) et current (15 min). "
                   "Elles sont tracées en séries distinctes, jamais fusionnées.", icon=":material/stacked_line_chart:")
    st.line_chart(chart, x_label="Horodatage (UTC)", y_label=f"{label} ({unit})", height=380)

    st.subheader("Mesures")
    st.dataframe(table(frame), hide_index=True, width="stretch", height=360,
                 column_config={"Horodatage (UTC)": st.column_config.DatetimeColumn(format="DD/MM/YYYY HH:mm")})
    st.caption(f"{len(frame)} lignes. Une cellule vide correspond à une valeur indisponible.")


if __name__ == "__main__":
    render()
