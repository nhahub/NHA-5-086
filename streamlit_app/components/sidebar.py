"""Sidebar brand header and live environment indicator."""

from __future__ import annotations

import streamlit as st

from streamlit_app.components.layout import status_pill_html
from streamlit_app.services.database import check_db_health


@st.cache_data(ttl=60, show_spinner=False)
def _cached_db_status() -> dict:
    return check_db_health()


def render_sidebar_chrome() -> None:
    """Render brand identity and warehouse connectivity status inside the sidebar."""
    with st.sidebar:
        st.markdown(
            """
            <div class="sidebar-brand">
                <div class="sidebar-brand-eyebrow">PROJECT GENESIS</div>
                <div class="sidebar-brand-title">TheLook Intelligence</div>
                <div class="sidebar-brand-sub">Gold Warehouse &amp; ML Studio</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

        db_status = _cached_db_status()
        if db_status.get("connected"):
            pill = status_pill_html(
                f"PostgreSQL · {db_status['latency_ms']} ms", variant="success"
            )
            detail = f"Database: <code>{db_status['database']}</code> · Schema: <code>gold</code>"
        else:
            pill = status_pill_html("PostgreSQL · Offline", variant="danger")
            detail = "Check DB_HOST / DB_PORT / .env"

        st.markdown(
            f"""
            <div class="sidebar-footer-card">
                <div style="margin-bottom:0.45rem;">{pill}</div>
                <div style="color:#94A3B8; line-height:1.45;">{detail}</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
