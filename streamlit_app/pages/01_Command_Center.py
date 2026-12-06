"""01 · Command Center — Executive Business Overview."""

from __future__ import annotations

import html
from pathlib import Path
import sys

import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from streamlit_app.components.charts import (  # noqa: E402
    PALETTE,
    render_chart_header,
    style_plotly_figure,
)
from streamlit_app.components.header import render_page_header  # noqa: E402
from streamlit_app.components.layout import (  # noqa: E402
    render_empty_state,
    render_section_header,
)
from streamlit_app.components.metrics import render_kpi_row  # noqa: E402
from streamlit_app.services.data_service import (  # noqa: E402
    get_customer_segments_summary,
    get_executive_kpis,
    get_executive_observations,
    get_monthly_sales,
    get_order_status_summary,
    get_top_categories,
)
from streamlit_app.services.database import DatabaseQueryError  # noqa: E402
from streamlit_app.utils.formatting import (  # noqa: E402
    format_currency,
    format_number,
    format_percent,
)

render_page_header(
    eyebrow="01 · COMMAND CENTER",
    title="Executive Business Overview",
    subtitle=(
        "Live commercial performance across the PostgreSQL Gold warehouse — "
        "revenue, margin, order velocity, customer segments, and category leaders."
    ),
    badge_label="Gold Schema · Read-Only",
    badge_variant="info",
)

try:
    kpis = get_executive_kpis()
    monthly = get_monthly_sales()
    statuses = get_order_status_summary()
    categories = get_top_categories(limit=10)
    segments = get_customer_segments_summary()
    observations = get_executive_observations()
except DatabaseQueryError as exc:
    st.error(f"Could not load Gold warehouse metrics: {exc}")
    st.stop()

# ---------------------------------------------------------------------------
# KPI GRID (Two crisp 4-card rows)
# ---------------------------------------------------------------------------
render_section_header(
    "Core Warehouse KPIs",
    f"Coverage: {kpis['min_order_date']} to {kpis['max_order_date']}",
)

render_kpi_row(
    [
        {
            "label": "Total Revenue",
            "value": format_currency(kpis["total_revenue"]),
            "delta": f"Across {format_number(kpis['total_orders'])} orders",
            "accent": "cyan",
        },
        {
            "label": "Total Profit",
            "value": format_currency(kpis["total_profit"]),
            "delta": f"Gross margin {format_percent(kpis['profit_margin_pct'])}",
            "accent": "emerald",
        },
        {
            "label": "Total Orders",
            "value": format_number(kpis["total_orders"]),
            "delta": f"{format_number(kpis['total_units_sold'])} units sold",
            "accent": "violet",
        },
        {
            "label": "Average Order Value",
            "value": format_currency(kpis["avg_order_value"]),
            "delta": "Revenue / distinct order",
            "accent": "amber",
        },
    ]
)

st.markdown("<div style='height:0.85rem;'></div>", unsafe_allow_html=True)

render_kpi_row(
    [
        {
            "label": "Registered Customers",
            "value": format_number(kpis["total_customers"]),
            "delta": f"{format_number(kpis['ordering_customers'])} with ≥1 order",
            "accent": "cyan",
        },
        {
            "label": "Avg Revenue / Active Buyer",
            "value": format_currency(kpis["avg_rev_per_ordering_customer"]),
            "delta": f"{format_currency(kpis['avg_rev_per_registered_customer'])} / all users",
            "accent": "violet",
        },
        {
            "label": "Active Product Catalog",
            "value": format_number(kpis["total_products"]),
            "delta": "Excluding unknown placeholder",
            "accent": "emerald",
        },
        {
            "label": "Total Units Sold",
            "value": format_number(kpis["total_units_sold"]),
            "delta": "Line items in gold.fact_sales",
            "accent": "amber",
        },
    ]
)

# ---------------------------------------------------------------------------
# PRIMARY ANALYTICS CHARTS
# ---------------------------------------------------------------------------
render_section_header(
    "Commercial Trajectory & Portfolio Mix",
    "Backed by gold.vw_monthly_sales, gold.vw_orders, and gold.vw_category_performance",
)

col_left, col_right = st.columns([1.65, 1.0], gap="medium")

with col_left:
    render_chart_header(
        "Monthly Revenue, Profit & Order Volume",
        "42-month timeline from gold.vw_monthly_sales (2019-01 through 2022-06 partial)",
    )
    if monthly.empty:
        render_empty_state("No Monthly Sales", "gold.vw_monthly_sales returned 0 rows.")
    else:
        fig = make_subplots(specs=[[{"secondary_y": True}]])
        fig.add_trace(
            go.Scatter(
                x=monthly["period"],
                y=monthly["revenue"],
                name="Revenue ($)",
                mode="lines",
                line=dict(color=PALETTE[0], width=2.5),
                fill="tozeroy",
                fillcolor="rgba(34, 211, 238, 0.08)",
            ),
            secondary_y=False,
        )
        fig.add_trace(
            go.Scatter(
                x=monthly["period"],
                y=monthly["profit"],
                name="Profit ($)",
                mode="lines",
                line=dict(color=PALETTE[2], width=2.2),
            ),
            secondary_y=False,
        )
        fig.add_trace(
            go.Bar(
                x=monthly["period"],
                y=monthly["orders"],
                name="Orders",
                marker_color="rgba(139, 92, 246, 0.35)",
                opacity=0.65,
            ),
            secondary_y=True,
        )
        style_plotly_figure(fig, height=380, x_title="Month")
        fig.update_yaxes(title_text="USD ($)", secondary_y=False)
        fig.update_yaxes(
            title_text="Orders",
            secondary_y=True,
            showgrid=False,
        )
        st.plotly_chart(fig, width="stretch")

with col_right:
    render_chart_header(
        "Order Lifecycle Mix",
        "Distinct orders by status from gold.vw_orders",
    )
    if statuses.empty:
        render_empty_state("No Orders", "gold.vw_orders returned 0 rows.")
    else:
        fig_status = px.bar(
            statuses.sort_values("order_count", ascending=True),
            x="order_count",
            y="status",
            orientation="h",
            text="order_count",
            color="status",
            color_discrete_sequence=PALETTE,
        )
        fig_status.update_traces(
            texttemplate="%{text:,}",
            textposition="outside",
            cliponaxis=False,
            showlegend=False,
        )
        style_plotly_figure(
            fig_status,
            height=380,
            x_title="Orders",
            y_title=None,
            show_legend=False,
            margin=dict(l=16, r=42, t=24, b=16),
        )
        st.plotly_chart(fig_status, width="stretch")

col_cat, col_seg = st.columns([1.25, 1.0], gap="medium")

with col_cat:
    render_chart_header(
        "Top 10 Product Categories by Revenue",
        "Color intensity reflects gross profit margin (%)",
    )
    if categories.empty:
        render_empty_state("No Category Data", "gold.vw_category_performance returned 0 rows.")
    else:
        cat_sorted = categories.sort_values("revenue", ascending=True)
        fig_cat = px.bar(
            cat_sorted,
            x="revenue",
            y="category",
            orientation="h",
            color="margin_pct",
            color_continuous_scale=["#8B5CF6", "#22D3EE", "#10B981"],
            hover_data=["department", "profit", "items_sold", "return_rate_pct"],
        )
        style_plotly_figure(
            fig_cat,
            height=360,
            x_title="Revenue ($)",
            y_title=None,
            show_legend=False,
        )
        fig_cat.update_coloraxes(colorbar_title="Margin %")
        st.plotly_chart(fig_cat, width="stretch")

with col_seg:
    render_chart_header(
        "Customer Lifecycle Segments",
        "From gold.vw_customer_segments (79,894 ordering buyers)",
    )
    if segments.empty:
        render_empty_state("No Segments", "gold.vw_customer_segments returned 0 rows.")
    else:
        fig_seg = go.Figure(
            data=[
                go.Pie(
                    labels=segments["segment"],
                    values=segments["customers"],
                    hole=0.58,
                    marker=dict(
                        colors=[PALETTE[3], PALETTE[1], PALETTE[0], PALETTE[2]],
                        line=dict(color="#080A0F", width=2),
                    ),
                    textinfo="label+percent",
                    textfont=dict(size=12, color="#F1F5F9"),
                )
            ]
        )
        style_plotly_figure(fig_seg, height=360, show_legend=True)
        st.plotly_chart(fig_seg, width="stretch")

# ---------------------------------------------------------------------------
# FACTUAL OBSERVATIONS & WORKSPACE SHORTCUTS
# ---------------------------------------------------------------------------
col_obs, col_nav = st.columns([1.45, 1.0], gap="medium")

with col_obs:
    render_section_header("Query-Verified Observations", "Computed directly from Gold SQL views")
    for obs in observations:
        st.markdown(
            f"""
            <div class="insight-item">
                <span class="insight-tag">{html.escape(obs['tag'])}</span>
                <div class="insight-body">{obs['text']}</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

with col_nav:
    render_section_header("Workspace Shortcuts", "Jump to specialized modules")
    sc1, sc2 = st.columns(2, gap="small")
    with sc1:
        if st.button("Open Data Explorer", width="stretch", key="nav_explorer"):
            st.switch_page("pages/02_Data_Explorer.py")
        if st.button("Open ML Lab", width="stretch", key="nav_ml"):
            st.switch_page("pages/04_Machine_Learning_Lab.py")
        if st.button("Pipeline Architecture", width="stretch", key="nav_arch"):
            st.switch_page("pages/05_Pipeline_Architecture.py")
    with sc2:
        if st.button("Business Intelligence", width="stretch", key="nav_bi"):
            st.switch_page("pages/03_Business_Intelligence.py")
        if st.button("Pipeline Monitoring", width="stretch", key="nav_mon"):
            st.switch_page("pages/06_Pipeline_Monitoring.py")
