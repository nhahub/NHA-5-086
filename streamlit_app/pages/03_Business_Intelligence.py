"""03 · Business Intelligence — Multi-Dimensional Analytics Studio."""

from __future__ import annotations

from datetime import date
from pathlib import Path
import sys

import plotly.express as px
import plotly.graph_objects as go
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
from streamlit_app.components.tables import render_data_table  # noqa: E402
from streamlit_app.services.data_service import (  # noqa: E402
    get_bi_customer_and_geo,
    get_bi_filter_options,
    get_bi_orders_and_inventory,
    get_bi_product_and_brand,
    get_bi_summary_and_monthly,
    get_customer_segments_summary,
)
from streamlit_app.services.database import DatabaseQueryError  # noqa: E402
from streamlit_app.utils.formatting import (  # noqa: E402
    format_currency,
    format_number,
    format_percent,
)

render_page_header(
    eyebrow="03 · BUSINESS INTELLIGENCE",
    title="Interactive Analytics Studio",
    subtitle=(
        "Slice revenue, profitability, product mix, customer demographics, geography, "
        "and fulfillment across the PostgreSQL Gold dimensional model."
    ),
    badge_label="Live Filtered SQL",
    badge_variant="violet",
)

try:
    opts = get_bi_filter_options()
except DatabaseQueryError as exc:
    st.error(f"Could not load BI filter dimensions: {exc}")
    st.stop()

min_d: date = opts["min_date"]
max_d: date = opts["max_date"]

# ---------------------------------------------------------------------------
# GLOBAL FILTER BAR
# ---------------------------------------------------------------------------
with st.container(border=True):
    f1, f2, f3, f4, f5 = st.columns([1.2, 0.9, 1.0, 1.0, 1.0], gap="small")
    with f1:
        date_range = st.date_input(
            "Order Date Range",
            value=(min_d, max_d),
            min_value=min_d,
            max_value=max_d,
        )
    with f2:
        sel_depts = st.multiselect("Department", options=opts["departments"], default=[])
    with f3:
        sel_cats = st.multiselect("Category", options=opts["categories"], default=[])
    with f4:
        sel_brands = st.multiselect(
            "Brand (Top 60)", options=opts["top_brands"], default=[]
        )
    with f5:
        sel_statuses = st.multiselect("Order Status", options=opts["statuses"], default=[])

if isinstance(date_range, tuple) and len(date_range) == 2:
    start_date, end_date = date_range[0], date_range[1]
else:
    start_date, end_date = min_d, max_d

if start_date > end_date:
    st.warning("Start date must be on or before end date. Resetting to full range.")
    start_date, end_date = min_d, max_d

filter_args = (
    start_date,
    end_date,
    tuple(sel_depts),
    tuple(sel_cats),
    tuple(sel_brands),
    tuple(sel_statuses),
)

try:
    totals, monthly_df = get_bi_summary_and_monthly(*filter_args)
except DatabaseQueryError as exc:
    st.error(f"BI query failed: {exc}")
    st.stop()

if int(totals.get("total_orders", 0)) == 0:
    render_empty_state(
        "No Matching Transactions",
        "No records matched the active filter combination. Broaden your filters above.",
    )
    st.stop()

render_kpi_row(
    [
        {
            "label": "Filtered Revenue",
            "value": format_currency(totals["total_revenue"]),
            "delta": f"{format_number(totals['total_orders'])} orders",
            "accent": "cyan",
        },
        {
            "label": "Filtered Profit",
            "value": format_currency(totals["total_profit"]),
            "delta": f"Margin {format_percent(totals['margin_pct'])}",
            "accent": "emerald",
        },
        {
            "label": "Average Order Value",
            "value": format_currency(totals["avg_order_value"]),
            "delta": f"{format_number(totals['total_units'])} units sold",
            "accent": "violet",
        },
        {
            "label": "Active Buyers · Return Rate",
            "value": format_number(totals["unique_customers"]),
            "delta": f"Item return rate {format_percent(totals['return_rate_pct'])}",
            "accent": "amber",
        },
    ]
)

st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)

tab_rev, tab_prod, tab_cust, tab_ord = st.tabs(
    [
        "Revenue Analytics",
        "Product & Brand Analytics",
        "Customer & Geo Analytics",
        "Orders & Inventory Analytics",
    ]
)

# ---------------------------------------------------------------------------
# TAB 1: REVENUE ANALYTICS
# ---------------------------------------------------------------------------
with tab_rev:
    c1, c2 = st.columns([1.4, 1.0], gap="medium")
    with c1:
        render_chart_header(
            "Monthly Revenue & Profit Trajectory",
            "Filtered monthly totals from gold.fact_sales",
        )
        fig_m = go.Figure()
        fig_m.add_trace(
            go.Scatter(
                x=monthly_df["period_label"],
                y=monthly_df["revenue"],
                name="Revenue",
                mode="lines+markers",
                line=dict(color=PALETTE[0], width=2.4),
                marker=dict(size=5),
            )
        )
        fig_m.add_trace(
            go.Scatter(
                x=monthly_df["period_label"],
                y=monthly_df["profit"],
                name="Profit",
                mode="lines+markers",
                line=dict(color=PALETTE[2], width=2.2),
                marker=dict(size=5),
            )
        )
        style_plotly_figure(fig_m, height=370, x_title="Month", y_title="USD ($)")
        st.plotly_chart(fig_m, width="stretch")

    with c2:
        render_chart_header(
            "Monthly Gross Margin (%) & AOV",
            "Profitability and basket size stability over time",
        )
        fig_margin = px.line(
            monthly_df,
            x="period_label",
            y="margin_pct",
            markers=True,
            color_discrete_sequence=[PALETTE[1]],
        )
        style_plotly_figure(
            fig_margin, height=370, x_title="Month", y_title="Profit Margin (%)", show_legend=False
        )
        st.plotly_chart(fig_margin, width="stretch")

    cats_df, brands_df, prods_df = get_bi_product_and_brand(*filter_args)
    r1, r2 = st.columns([1.1, 1.0], gap="medium")
    with r1:
        render_chart_header(
            "Revenue Breakdown by Department & Category",
            "Hierarchical treemap sized by revenue",
        )
        if not cats_df.empty:
            fig_tree = px.treemap(
                cats_df,
                path=["department", "category"],
                values="revenue",
                color="margin_pct",
                color_continuous_scale=["#8B5CF6", "#22D3EE", "#10B981"],
                hover_data=["profit", "items_sold"],
            )
            style_plotly_figure(fig_tree, height=380, show_legend=False)
            fig_tree.update_coloraxes(colorbar_title="Margin %")
            st.plotly_chart(fig_tree, width="stretch")

    with r2:
        render_chart_header(
            "Monthly Revenue Table",
            "Exact period numbers for the active filter slice",
        )
        render_data_table(
            monthly_df[
                ["period_label", "orders", "units_sold", "revenue", "profit", "margin_pct", "avg_order_value"]
            ].sort_values("period_label", ascending=False),
            height=380,
        )

# ---------------------------------------------------------------------------
# TAB 2: PRODUCT & BRAND ANALYTICS
# ---------------------------------------------------------------------------
with tab_prod:
    p1, p2 = st.columns(2, gap="medium")
    with p1:
        render_chart_header(
            "Category Profitability vs. Return Rate",
            "Bubble size represents items sold",
        )
        if not cats_df.empty:
            fig_scat = px.scatter(
                cats_df,
                x="margin_pct",
                y="return_rate_pct",
                size="items_sold",
                color="department",
                hover_name="category",
                color_discrete_sequence=[PALETTE[0], PALETTE[1]],
            )
            style_plotly_figure(
                fig_scat, height=380, x_title="Profit Margin (%)", y_title="Return Rate (%)"
            )
            st.plotly_chart(fig_scat, width="stretch")

    with p2:
        render_chart_header(
            "Top 15 Brands by Revenue",
            "Color indicates gross profit margin (%)",
        )
        if not brands_df.empty:
            top_b = brands_df.head(15).sort_values("revenue", ascending=True)
            fig_b = px.bar(
                top_b,
                x="revenue",
                y="brand",
                orientation="h",
                color="margin_pct",
                color_continuous_scale=["#8B5CF6", "#22D3EE", "#10B981"],
                hover_data=["profit", "orders", "products"],
            )
            style_plotly_figure(
                fig_b, height=380, x_title="Revenue ($)", y_title=None, show_legend=False
            )
            st.plotly_chart(fig_b, width="stretch")

    render_section_header("Top 20 Products", "Ranked by revenue within active filters")
    render_data_table(prods_df, height=360)

# ---------------------------------------------------------------------------
# TAB 3: CUSTOMER & GEO ANALYTICS
# ---------------------------------------------------------------------------
with tab_cust:
    age_df, acq_df, geo_df = get_bi_customer_and_geo(*filter_args)
    segments_df = get_customer_segments_summary()

    g1, g2 = st.columns(2, gap="medium")
    with g1:
        render_chart_header(
            "Revenue by Age Group & Gender",
            "Demographic contribution across filtered transactions",
        )
        if not age_df.empty:
            fig_age = px.bar(
                age_df,
                x="age_group",
                y="revenue",
                color="gender",
                barmode="group",
                color_discrete_sequence=[PALETTE[0], PALETTE[1], PALETTE[2]],
                hover_data=["customers", "orders", "profit"],
            )
            style_plotly_figure(fig_age, height=370, x_title="Age Group", y_title="Revenue ($)")
            st.plotly_chart(fig_age, width="stretch")

    with g2:
        render_chart_header(
            "Acquisition Channel Performance",
            "Revenue & buyer count by traffic acquisition source",
        )
        if not acq_df.empty:
            fig_acq = px.bar(
                acq_df,
                x="acquisition_source",
                y="revenue",
                color="customers",
                color_continuous_scale=["#8B5CF6", "#22D3EE"],
                hover_data=["orders", "profit"],
            )
            style_plotly_figure(
                fig_acq, height=370, x_title="Acquisition Source", y_title="Revenue ($)"
            )
            st.plotly_chart(fig_acq, width="stretch")

    g3, g4 = st.columns([1.25, 1.0], gap="medium")
    with g3:
        render_chart_header(
            "Top Countries by Revenue",
            "Geographic breakdown from gold.dim_location",
        )
        if not geo_df.empty:
            fig_geo = px.bar(
                geo_df.head(12).sort_values("revenue", ascending=True),
                x="revenue",
                y="country",
                orientation="h",
                color="profit",
                color_continuous_scale=["#8B5CF6", "#22D3EE", "#10B981"],
                hover_data=["customers", "orders"],
            )
            style_plotly_figure(fig_geo, height=370, x_title="Revenue ($)", y_title=None)
            st.plotly_chart(fig_geo, width="stretch")

    with g4:
        render_chart_header(
            "Warehouse Customer Segments (All-Time)",
            "From gold.vw_customer_segments",
        )
        render_data_table(segments_df, height=370)

# ---------------------------------------------------------------------------
# TAB 4: ORDERS & INVENTORY ANALYTICS
# ---------------------------------------------------------------------------
with tab_ord:
    order_dist_df, status_df, inv_df = get_bi_orders_and_inventory(*filter_args)
    o1, o2 = st.columns(2, gap="medium")
    with o1:
        render_chart_header(
            "Order Value Distribution",
            "Histogram of order revenue (sampled up to 8,000 filtered orders)",
        )
        if not order_dist_df.empty:
            fig_hist = px.histogram(
                order_dist_df,
                x="order_revenue",
                nbins=45,
                color_discrete_sequence=[PALETTE[0]],
            )
            style_plotly_figure(
                fig_hist,
                height=360,
                x_title="Order Revenue ($)",
                y_title="Orders",
                show_legend=False,
            )
            st.plotly_chart(fig_hist, width="stretch")

    with o2:
        render_chart_header(
            "Monthly Order Volume & AOV",
            "Order count vs average order value across filtered months",
        )
        fig_aov = px.bar(
            monthly_df,
            x="period_label",
            y="orders",
            color="avg_order_value",
            color_continuous_scale=["#8B5CF6", "#22D3EE"],
        )
        style_plotly_figure(fig_aov, height=360, x_title="Month", y_title="Orders")
        st.plotly_chart(fig_aov, width="stretch")

    o3, o4 = st.columns([1.0, 1.3], gap="medium")
    with o3:
        render_chart_header("Order Status Breakdown", "Filtered summary")
        render_data_table(status_df, height=320)
    with o4:
        render_chart_header(
            "Distribution Center Inventory Status (Warehouse Snapshot)",
            "From gold.vw_inventory_status",
        )
        render_data_table(inv_df, height=320)
