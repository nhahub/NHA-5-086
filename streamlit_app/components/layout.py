"""Layout, CSS injection, section headers, and status helpers."""

from __future__ import annotations

import html
from pathlib import Path

import streamlit as st

THEME_CSS_PATH = Path(__file__).resolve().parents[1] / "styles" / "theme.css"


def apply_theme() -> None:
    """Inject the centralized dark theme stylesheet once per render."""
    if THEME_CSS_PATH.exists():
        css = THEME_CSS_PATH.read_text(encoding="utf-8")
        st.markdown(f"<style>{css}</style>", unsafe_allow_html=True)


def render_section_header(title: str, caption: str = "") -> None:
    """Render a consistent section title with optional right-aligned caption."""
    safe_title = html.escape(title)
    safe_caption = html.escape(caption)
    cap_html = f'<span class="section-caption">{safe_caption}</span>' if safe_caption else ""
    st.markdown(
        f"""
        <div class="section-head">
            <span class="section-title">{safe_title}</span>
            {cap_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def status_pill_html(label: str, variant: str = "info") -> str:
    """Return HTML for a compact semantic status pill (success|warning|danger|info|violet)."""
    allowed = {"success", "warning", "danger", "info", "violet"}
    cls = variant if variant in allowed else "info"
    return (
        f'<span class="status-pill pill-{cls}">'
        f'<span class="pill-dot"></span>{html.escape(label)}'
        f"</span>"
    )


def render_empty_state(title: str, message: str) -> None:
    """Render a sleek empty state panel."""
    st.markdown(
        f"""
        <div class="empty-state">
            <div style="font-weight:600; font-size:1rem; color:#F1F5F9; margin-bottom:0.35rem;">
                {html.escape(title)}
            </div>
            <div style="font-size:0.86rem; color:#94A3B8;">
                {html.escape(message)}
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
