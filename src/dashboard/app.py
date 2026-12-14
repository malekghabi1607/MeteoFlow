"""Point d'entrée Streamlit de MeteoFlow : streamlit run src/dashboard/app.py (lecture seule)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import streamlit as st  # noqa: E402

from src.dashboard import components as ui  # noqa: E402


st.set_page_config(page_title="MeteoFlow", page_icon=":material/partly_cloudy_day:", layout="wide",
                   initial_sidebar_state="auto")
ui.keep_filters()

pages = st.navigation([
    st.Page("views/current.py", title="Vue actuelle", icon=":material/thermostat:", url_path="vue-actuelle", default=True),
    st.Page("views/history.py", title="Historique", icon=":material/history:", url_path="historique"),
    st.Page("views/comparison.py", title="Comparaison", icon=":material/compare_arrows:", url_path="comparaison"),
], position="sidebar")

ui.sidebar()
st.markdown("# :blue[MeteoFlow]")
st.caption("Plateforme de suivi météorologique")
ui.live(ui.status_bar)
pages.run()
ui.footer()
