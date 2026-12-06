"""Consistent executive page header component."""

from __future__ import annotations

import html

import streamlit as st

from streamlit_app.components.layout import status_pill_html


def render_page_header(
    eyebrow: str,
    title: str,
    subtitle: str,
    badge_label: str | None = None,
    badge_variant: str = "info",
) -> None:
    """Render a high-contrast page header with optional right-side status pill."""
    badge_html = (
        f"<div>{status_pill_html(badge_label, badge_variant)}</div>"
        if badge_label
        else ""
    )
    st.markdown(
        f"""
        <div class="genesis-header">
            <div>
                <div class="genesis-eyebrow">{html.escape(eyebrow)}</div>
                <h1 class="genesis-title">{html.escape(title)}</h1>
                <div class="genesis-subtitle">{html.escape(subtitle)}</div>
            </div>
            {badge_html}
        </div>
        """,
        unsafe_allow_html=True,
    )
