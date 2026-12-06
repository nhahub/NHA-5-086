"""Centralized Plotly theme and chart container helpers."""

from __future__ import annotations

import html

import plotly.graph_objects as go
import streamlit as st

PALETTE = [
    "#22D3EE",  # Cyan
    "#8B5CF6",  # Violet
    "#10B981",  # Emerald
    "#F59E0B",  # Amber
    "#EC4899",  # Rose
    "#38BDF8",  # Sky
    "#A78BFA",  # Soft Violet
]


def style_plotly_figure(
    fig: go.Figure,
    height: int = 380,
    x_title: str | None = None,
    y_title: str | None = None,
    show_legend: bool = True,
    margin: dict[str, int] | None = None,
) -> go.Figure:
    """Apply consistent dark charcoal/obsidian styling to any Plotly figure."""
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="rgba(14, 18, 26, 0.0)",
        plot_bgcolor="rgba(14, 18, 26, 0.0)",
        font=dict(
            family="Inter, -apple-system, BlinkMacSystemFont, sans-serif",
            size=12,
            color="#CBD5E1",
        ),
        height=height,
        margin=margin or dict(l=16, r=16, t=28, b=16),
        showlegend=show_legend,
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="right",
            x=1.0,
            bgcolor="rgba(0,0,0,0)",
            font=dict(size=11, color="#94A3B8"),
        ),
        hoverlabel=dict(
            bgcolor="#131823",
            bordercolor="rgba(34, 211, 238, 0.4)",
            font=dict(color="#F1F5F9", size=12),
        ),
    )
    fig.update_xaxes(
        title=x_title,
        showgrid=False,
        linecolor="rgba(255,255,255,0.08)",
        tickfont=dict(color="#94A3B8", size=11),
        title_font=dict(color="#94A3B8", size=11),
    )
    fig.update_yaxes(
        title=y_title,
        gridcolor="rgba(255,255,255,0.06)",
        zerolinecolor="rgba(255,255,255,0.08)",
        tickfont=dict(color="#94A3B8", size=11),
        title_font=dict(color="#94A3B8", size=11),
    )
    return fig


def render_chart_header(title: str, subtitle: str = "") -> None:
    """Render a subtle card title header above a chart."""
    sub_html = (
        f'<div class="surface-card-sub">{html.escape(subtitle)}</div>'
        if subtitle
        else ""
    )
    st.markdown(
        f"""
        <div style="margin-bottom:0.25rem;">
            <div class="surface-card-title">{html.escape(title)}</div>
            {sub_html}
        </div>
        """,
        unsafe_allow_html=True,
    )
