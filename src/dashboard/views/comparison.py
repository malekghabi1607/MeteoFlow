"""Page 3 — Comparaison : situation actuelle (Redis) et statistiques par période (PostgreSQL)."""
import pandas as pd
import streamlit as st

from src.dashboard import components as ui
from src.dashboard.data_postgres import VARIABLES, InvalidFilter


def current_frame(data: dict) -> pd.DataFrame:
    return pd.DataFrame([{"Ville": s["name"], **{c: s[c] for c in VARIABLES}} for s in data["stations"]])


def current_comparison() -> None:
    try:
        data = ui.current_indicators()
    except ui.SourceUnavailable as error:
        ui.show_unavailable(error)
        return
    if not data["available"]:
        st.warning("Les indicateurs Redis ne sont pas encore initialisés.", icon=":material/hourglass_top:")
        return
    frame = current_frame(data)
    # Un graphique par variable : jamais deux unités sur le même axe.
    for column, (variable, (label, unit)) in zip(st.columns(3), VARIABLES.items()):
        values = frame[["Ville", variable]].dropna()
        with column:
            st.markdown(f"**{label} ({unit})**")
            if values.empty:
                st.caption("indisponible")
            else:
                st.bar_chart(values, x="Ville", y=variable, x_label="Ville", y_label=f"{label} ({unit})", height=260)
    missing = [s["name"] for s in data["stations"] if s["observed_at"] is None]
    if missing:
        st.caption(f"Sans mesure : {', '.join(missing)} (indisponible).")
    ranking = " · ".join(f"{rank}. {name} {ui.fmt(score, '°C')}"
                         for rank, (_, name, score) in enumerate(data["ranking"], start=1))
    st.markdown(f"**Classement des températures** : {ranking or 'indisponible'}")


def period_comparison() -> None:
    filters = ui.period_filters("compare")
    if filters is None:
        return
    variable = filters["variable"]
    label, unit = VARIABLES[variable]
    try:
        frame = ui.comparison(filters["stations"], filters["start"], filters["end"], filters["source"], variable)
    except InvalidFilter as error:
        st.warning(str(error), icon=":material/filter_alt_off:")
        return
    except ui.SourceUnavailable as error:
        ui.show_unavailable(error)
        return
    if frame["Mesures"].sum() == 0:
        st.info("Aucune mesure pour ces filtres sur cette période.", icon=":material/search_off:")
        return
    if filters["source"] is None:
        st.caption("Toutes les sources : les mesures horaires (archive) et 15 min (current) sont comptées ensemble ; "
                   "choisir une source pour comparer une seule fréquence.")
    stats = frame.set_index("Ville")
    left, right = st.columns([3, 2])
    with left:
        st.markdown(f"**Minimum, moyenne et maximum — {label} ({unit})**")
        st.bar_chart(stats[["Minimum", "Moyenne", "Maximum"]].dropna(how="all"), stack=False,
                     color=["#9cc3e6", "#1f6fb2", "#0b3d66"],
                     x_label="Ville", y_label=f"{label} ({unit})", height=320)
    with right:
        st.markdown("**Nombre de mesures par ville**")
        st.bar_chart(stats[["Mesures"]], x_label="Ville", y_label="Mesures", height=320)
    summary = frame.drop(columns="station_id")
    for column in ("Minimum", "Moyenne", "Maximum"):
        summary[column] = summary[column].map(lambda v: ui.fmt(None if pd.isna(v) else v, unit, 2))
    st.dataframe(summary, hide_index=True, width="stretch")
    st.caption("Les moyennes, minimums et maximums portent uniquement sur les mesures disponibles de la période.")


def render() -> None:
    ui.page_header("Comparaison", "Comparer les villes : situation actuelle (Redis) et statistiques par période "
                                  "(PostgreSQL).")
    st.subheader("A — Situation actuelle (Redis)")
    ui.replay_notice()
    ui.live(current_comparison)
    st.subheader("B — Statistiques par période (PostgreSQL)")
    period_comparison()


if __name__ == "__main__":
    render()
