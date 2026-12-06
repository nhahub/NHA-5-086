"""Reusable KPI card grid component."""

from __future__ import annotations

import html
from typing import Sequence

import streamlit as st


def render_kpi_row(items: Sequence[dict[str, str]]) -> None:
    """Render a row of styled KPI cards.

    Each item accepts: label, value, delta (optional), accent (cyan|violet|emerald|amber).
    """
    if not items:
        return
    cols = st.columns(len(items), gap="medium")
    for col, item in zip(cols, items):
        accent = item.get("accent", "cyan")
        label = html.escape(str(item.get("label", "")))
        value = html.escape(str(item.get("value", "—")))
        delta = item.get("delta", "")
        delta_html = (
            f'<div class="kpi-delta">{html.escape(str(delta))}</div>'
            if delta
            else ""
        )
        with col:
            st.markdown(
                f"""
                <div class="kpi-card kpi-accent-{accent}">
                    <div class="kpi-label">{label}</div>
                    <div class="kpi-value">{value}</div>
                    {delta_html}
                </div>
                """,
                unsafe_allow_html=True,
            )
