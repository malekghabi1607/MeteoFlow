"""Page 1 — Vue actuelle : indicateurs Redis actualisés toutes les 2 s."""
import pandas as pd
import streamlit as st

from src.dashboard import components as ui
from src.dashboard.data_postgres import SOURCE_LABELS


def latest_table(data: dict) -> pd.DataFrame:
    return pd.DataFrame([{
        "Ville": s["name"],
        "Température": ui.fmt(s["temperature_c"], "°C"),
        "Humidité": ui.fmt(s["humidity_pct"], "%", 0),
        "Vent": ui.fmt(s["wind_speed_kmh"], "km/h"),
        "Source": SOURCE_LABELS.get(s["source"], s["source"]) or ui.UNAVAILABLE,
        "Horodatage de la mesure": ui.fmt_time(s["observed_at"]),
        "Mesures stockées": ui.fmt_count(s["measurement_count"]),
    } for s in data["stations"]])


def ranking_frame(data: dict) -> pd.DataFrame:
    return pd.DataFrame([{"Ville": name, "Température (°C)": score} for _, name, score in data["ranking"]])


def indicators() -> None:
    try:
        data = ui.current_indicators()
    except ui.SourceUnavailable as error:
        ui.show_unavailable(error)
        return
    if not data["available"]:
        st.warning("Les indicateurs Redis ne sont pas encore initialisés : en attente du consommateur "
                   "(reconstruction depuis PostgreSQL au démarrage).", icon=":material/hourglass_top:")
        return
    columns = st.columns(4)
    columns[0].metric("Mesures distinctes", ui.fmt_count(data["total_count"]), border=True,
                      help="Nombre de mesures distinctes stockées dans PostgreSQL, projeté dans Redis.")
    columns[1].metric("Villes suivies", f"{data['tracked_stations']} / {len(data['stations'])}", border=True)
    columns[2].metric("Moyenne des températures", ui.fmt(data["average_latest_temperature_c"], "°C", 2),
                      border=True, help="Moyenne de la dernière température disponible de chaque ville.")
    columns[3].metric("Villes disposant de mesures",
                      f"{data['stations_with_measurements']} / {len(data['stations'])}", border=True)

    st.subheader("Dernière mesure de chaque ville")
    st.dataframe(latest_table(data), hide_index=True, width="stretch")
    st.caption("Horodatages en UTC. « indisponible » : aucune valeur mesurée, jamais remplacée par zéro.")

    st.subheader("Classement des dernières températures")
    ranking = ranking_frame(data)
    if ranking.empty:
        st.info("Aucune température disponible pour établir le classement.")
        return
    left, right = st.columns([3, 2])
    left.bar_chart(ranking, x="Ville", y="Température (°C)", horizontal=True, sort="-Température (°C)",
                   x_label="Ville", y_label="Température (°C)", height=260)
    ranking.insert(0, "Rang", range(1, len(ranking) + 1))
    ranking["Température (°C)"] = ranking["Température (°C)"].map(lambda v: ui.fmt(v, "°C"))
    right.dataframe(ranking, hide_index=True, width="stretch")


def render() -> None:
    ui.page_header("Vue actuelle", "Dernières mesures et indicateurs agrégés, lus dans Redis.")
    ui.replay_notice()
    ui.live(indicators)


if __name__ == "__main__":
    render()
