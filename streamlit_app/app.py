"""Project Genesis — TheLook Enterprise Analytics & Machine Learning Platform."""

from __future__ import annotations

from pathlib import Path
import sys

import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from streamlit_app.components.layout import apply_theme  # noqa: E402
from streamlit_app.components.sidebar import render_sidebar_chrome  # noqa: E402

st.set_page_config(
    page_title="Project Genesis · TheLook Analytics & ML",
    page_icon="◆",
    layout="wide",
    initial_sidebar_state="expanded",
)

apply_theme()
render_sidebar_chrome()

PAGES = {
    "Analytics": [
        st.Page(
            "pages/01_Command_Center.py",
            title="Command Center",
            icon=":material/space_dashboard:",
            default=True,
        ),
        st.Page(
            "pages/02_Data_Explorer.py",
            title="Data Explorer",
            icon=":material/table_view:",
        ),
        st.Page(
            "pages/03_Business_Intelligence.py",
            title="Business Intelligence",
            icon=":material/monitoring:",
        ),
    ],
    "Machine Learning": [
        st.Page(
            "pages/04_Machine_Learning_Lab.py",
            title="Machine Learning Lab",
            icon=":material/model_training:",
        ),
    ],
    "Data Engineering": [
        st.Page(
            "pages/05_Pipeline_Architecture.py",
            title="Pipeline Architecture",
            icon=":material/account_tree:",
        ),
        st.Page(
            "pages/06_Pipeline_Monitoring.py",
            title="Pipeline Monitoring",
            icon=":material/vital_signs:",
        ),
    ],
}

nav = st.navigation(PAGES, position="sidebar")
nav.run()
