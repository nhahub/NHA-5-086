"""07 · Inventory Intelligence — Stock Health, Distribution & Valuation Analytics."""

from __future__ import annotations

import math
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
from streamlit_app.components.tables import render_data_table  # noqa: E402
from streamlit_app.services.database import DatabaseQueryError  # noqa: E402
from streamlit_app.services.inventory_service import (  # noqa: E402
    DEFAULT_LOW_STOCK_THRESHOLD,
    STOCK_STATUS_ORDER,
    get_inventory_availability_trend,
    get_inventory_by_category_and_brand,
    get_inventory_by_distribution_center,
    get_inventory_filter_options,
    get_inventory_kpis,
    get_product_stock_distribution_and_extremes,
    query_inventory_details,
)
from streamlit_app.utils.formatting import (  # noqa: E402
    format_currency,
    format_number,
    format_percent,
)

render_page_header(
    eyebrow="DATAFORGE · INVENTORY INTELLIGENCE",
    title="Inventory Health & Stock Control",
    subtitle=(
        "Monitor available stock, out-of-stock exposure, low-stock SKUs, distribution center "
        "balance, and inventory valuation across gold.fact_inventory and gold.vw_inventory_status."
    ),
    badge_label="Gold Warehouse · Live SQL",
    badge_variant="emerald",
)

try:
    opts = get_inventory_filter_options()
except DatabaseQueryError as exc:
    st.error(f"Could not load inventory filter dimensions: {exc}")
    st.stop()

# ---------------------------------------------------------------------------
# FILTER BAR & LOW-STOCK THRESHOLD
# ---------------------------------------------------------------------------
with st.container(border=True):
    f1, f2, f3, f4, f5 = st.columns([1.0, 0.9, 1.0, 1.0, 0.95], gap="small")
    with f1:
        sel_dcs = st.multiselect(
            "Distribution Center",
            options=opts["distribution_centers"],
            default=[],
        )
    with f2:
        sel_depts = st.multiselect("Department", options=opts["departments"], default=[])
    with f3:
        sel_cats = st.multiselect("Category", options=opts["categories"], default=[])
    with f4:
        sel_brands = st.multiselect(
            "Brand (Top 80)", options=opts["brands"], default=[]
        )
    with f5:
        low_thresh = st.slider(
            "Low Stock Threshold (units)",
            min_value=1,
            max_value=15,
            value=DEFAULT_LOW_STOCK_THRESHOLD,
            help="Catalog products with 1 to N unsold units are flagged as Low Stock (0 = Out of Stock).",
        )

filter_tuple = (
    tuple(sel_depts),
    tuple(sel_cats),
    tuple(sel_brands),
    tuple(sel_dcs),
)

try:
    kpis = get_inventory_kpis(
        low_stock_threshold=low_thresh,
        departments=tuple(sel_depts),
        categories=tuple(sel_cats),
        brands=tuple(sel_brands),
        distribution_centers=tuple(sel_dcs),
    )
    dc_df = get_inventory_by_distribution_center()
    cat_df, brand_df = get_inventory_by_category_and_brand(*filter_tuple)
    dist_df, highest_df, lowest_df = get_product_stock_distribution_and_extremes(
        low_stock_threshold=low_thresh,
        departments=tuple(sel_depts),
        categories=tuple(sel_cats),
        brands=tuple(sel_brands),
        distribution_centers=tuple(sel_dcs),
        limit=15,
    )
    trend_df = get_inventory_availability_trend(*filter_tuple)
except DatabaseQueryError as exc:
    st.error(f"Could not load inventory intelligence metrics: {exc}")
    st.stop()

if kpis["total_products"] == 0 and kpis["total_inventory_items"] == 0:
    render_empty_state(
        "No Matching Inventory",
        "No inventory records matched the selected filter combination.",
    )
    st.stop()

# ---------------------------------------------------------------------------
# INVENTORY KPIs
# ---------------------------------------------------------------------------
render_section_header(
    "Inventory Snapshot KPIs",
    f"Low-stock rule: 1–{low_thresh} unsold units per product · 0 units = Out of Stock",
)

render_kpi_row(
    [
        {
            "label": "Total Inventory Items",
            "value": format_number(kpis["total_inventory_items"]),
            "delta": f"{format_number(kpis['total_products'])} catalog products",
            "accent": "cyan",
        },
        {
            "label": "Available Stock",
            "value": format_number(kpis["available_stock"]),
            "delta": f"{format_number(kpis['sold_items'])} sold ({format_percent(kpis['sold_pct'], 1)} sell-through)",
            "accent": "emerald",
        },
        {
            "label": "Out of Stock Products",
            "value": format_number(kpis["out_of_stock_products"]),
            "delta": "0 available units in inventory",
            "accent": "amber",
        },
        {
            "label": f"Low Stock Products (≤{low_thresh})",
            "value": format_number(kpis["low_stock_products"]),
            "delta": f"{format_number(kpis['healthy_stock_products'])} healthy (> {low_thresh} units)",
            "accent": "violet",
        },
        {
            "label": "In-Stock Cost Value",
            "value": format_currency(kpis["inventory_cost_value"], compact=True),
            "delta": f"Retail value {format_currency(kpis['inventory_retail_value'], compact=True)}",
            "accent": "cyan",
        },
    ]
)

st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)

# ---------------------------------------------------------------------------
# ANALYTICS TABS
# ---------------------------------------------------------------------------
tab_overview, tab_stock, tab_details = st.tabs(
    [
        "Distribution & Trends",
        "Highest & Lowest Stock",
        "Inventory Details Table",
    ]
)

with tab_overview:
    c1, c2 = st.columns([1.25, 1.0], gap="medium")
    with c1:
        render_chart_header(
            "Inventory by Distribution Center",
            "Unsold vs. sold items across all 10 fulfillment centers (gold.vw_inventory_status)",
        )
        if dc_df.empty:
            render_empty_state("No DC Data", "gold.vw_inventory_status returned 0 rows.")
        else:
            dc_sorted = dc_df.sort_values("in_stock_items", ascending=True)
            fig_dc = go.Figure()
            fig_dc.add_trace(
                go.Bar(
                    y=dc_sorted["distribution_center"],
                    x=dc_sorted["in_stock_items"],
                    name="Available Stock",
                    orientation="h",
                    marker_color=PALETTE[2],
                )
            )
            fig_dc.add_trace(
                go.Bar(
                    y=dc_sorted["distribution_center"],
                    x=dc_sorted["sold_items"],
                    name="Sold Items",
                    orientation="h",
                    marker_color="rgba(139, 92, 246, 0.55)",
                )
            )
            fig_dc.update_layout(barmode="stack")
            style_plotly_figure(fig_dc, height=380, x_title="Inventory Units")
            st.plotly_chart(fig_dc, width="stretch")

    with c2:
        render_chart_header(
            "Available Stock Distribution per Product",
            f"Product count by unsold unit count (threshold marker at {low_thresh} units)",
        )
        if dist_df.empty:
            render_empty_state("No Distribution Data", "No products matched filters.")
        else:
            colors = [
                "#EF4444"
                if q == 0
                else ("#F59E0B" if q <= low_thresh else PALETTE[0])
                for q in dist_df["available_qty"]
            ]
            fig_dist = go.Figure(
                data=[
                    go.Bar(
                        x=dist_df["available_qty"],
                        y=dist_df["product_count"],
                        marker_color=colors,
                        name="Products",
                    )
                ]
            )
            style_plotly_figure(
                fig_dist,
                height=380,
                x_title="Available Units per Product",
                y_title="Number of Products",
                show_legend=False,
            )
            st.plotly_chart(fig_dist, width="stretch")

    b1, b2 = st.columns(2, gap="medium")
    with b1:
        render_chart_header(
            "Inventory by Category",
            "Top 15 categories ranked by available stock & in-stock cost",
        )
        if cat_df.empty:
            render_empty_state("No Category Inventory", "No matching categories.")
        else:
            top_cats = cat_df.head(15).sort_values("available_stock", ascending=True)
            fig_cat = px.bar(
                top_cats,
                x="available_stock",
                y="category",
                orientation="h",
                color="in_stock_cost",
                color_continuous_scale=["#8B5CF6", "#22D3EE", "#10B981"],
                hover_data=["department", "product_count", "sold_items"],
            )
            style_plotly_figure(
                fig_cat, height=380, x_title="Available Stock (Units)", y_title=None, show_legend=False
            )
            fig_cat.update_coloraxes(colorbar_title="Cost ($)")
            st.plotly_chart(fig_cat, width="stretch")

    with b2:
        render_chart_header(
            "Top 15 Brands by Available Stock",
            "Brands holding the largest unsold inventory volume",
        )
        if brand_df.empty:
            render_empty_state("No Brand Inventory", "No matching brands.")
        else:
            top_brands = brand_df.head(15).sort_values("available_stock", ascending=True)
            fig_brand = px.bar(
                top_brands,
                x="available_stock",
                y="brand",
                orientation="h",
                color="in_stock_cost",
                color_continuous_scale=["#8B5CF6", "#22D3EE", "#10B981"],
                hover_data=["product_count", "sold_items"],
            )
            style_plotly_figure(
                fig_brand, height=380, x_title="Available Stock (Units)", y_title=None, show_legend=False
            )
            fig_brand.update_coloraxes(colorbar_title="Cost ($)")
            st.plotly_chart(fig_brand, width="stretch")

    render_chart_header(
        "Historical Inventory Intake, Sell-Through & Net Available Stock",
        "Derived from gold.fact_inventory created_date_key and sold_date_key",
    )
    if trend_df.empty:
        render_empty_state("No Trend Data", "No dated inventory movements found.")
    else:
        fig_trend = make_subplots(specs=[[{"secondary_y": True}]])
        fig_trend.add_trace(
            go.Bar(
                x=trend_df["period_label"],
                y=trend_df["units_received"],
                name="Units Added to Inventory",
                marker_color="rgba(34, 211, 238, 0.55)",
            ),
            secondary_y=False,
        )
        fig_trend.add_trace(
            go.Bar(
                x=trend_df["period_label"],
                y=trend_df["units_sold"],
                name="Units Sold",
                marker_color="rgba(245, 158, 11, 0.65)",
            ),
            secondary_y=False,
        )
        fig_trend.add_trace(
            go.Scatter(
                x=trend_df["period_label"],
                y=trend_df["cumulative_available_stock"],
                name="Cumulative Net Available Stock",
                mode="lines",
                line=dict(color=PALETTE[2], width=2.5),
            ),
            secondary_y=True,
        )
        fig_trend.update_layout(barmode="group")
        style_plotly_figure(fig_trend, height=370, x_title="Month")
        fig_trend.update_yaxes(title_text="Monthly Units", secondary_y=False)
        fig_trend.update_yaxes(title_text="Cumulative Available Units", secondary_y=True, showgrid=False)
        st.plotly_chart(fig_trend, width="stretch")

with tab_stock:
    s1, s2 = st.columns(2, gap="medium")
    with s1:
        render_section_header(
            "Lowest Stock & Out-of-Stock Products",
            "Products requiring immediate replenishment review",
        )
        if lowest_df.empty:
            render_empty_state("No Products", "No products matched filters.")
        else:
            render_data_table(lowest_df, height=440)

    with s2:
        render_section_header(
            "Highest Stock Products",
            "Products with largest on-hand unit counts",
        )
        if highest_df.empty:
            render_empty_state("No Products", "No products matched filters.")
        else:
            render_data_table(highest_df, height=440)

with tab_details:
    render_section_header(
        "Product Inventory Details",
        "Server-side filtered & paginated view across gold.fact_inventory",
    )
    d1, d2, d3, d4 = st.columns([1.4, 1.1, 0.85, 0.65], gap="small")
    with d1:
        inv_search = st.text_input(
            "Search product name, brand, or ID",
            placeholder="e.g. Nike, Calvin Klein, 11083...",
            key="inv_search_text",
        )
    with d2:
        inv_status_filter = st.multiselect(
            "Inventory Status",
            options=list(STOCK_STATUS_ORDER),
            default=[],
            key="inv_status_filter",
        )
    with d3:
        inv_sort_col = st.selectbox(
            "Sort by",
            options=[
                "available_qty",
                "in_stock_cost",
                "sold_qty",
                "total_units",
                "product_name",
                "brand",
                "distribution_center",
            ],
            index=0,
            key="inv_sort_col",
        )
    with d4:
        inv_sort_dir = st.selectbox("Order", options=["ASC", "DESC"], index=0, key="inv_sort_dir")

    state_sig = f"{filter_tuple}|{low_thresh}|{inv_search}|{inv_status_filter}|{inv_sort_col}|{inv_sort_dir}"
    if st.session_state.get("inv_state_sig") != state_sig:
        st.session_state["inv_state_sig"] = state_sig
        st.session_state["inv_page"] = 1

    p_size_col, prev_c, info_c, next_c, exp_c = st.columns([0.85, 0.7, 1.5, 0.7, 1.0], gap="small")
    with p_size_col:
        inv_page_size = st.selectbox("Rows / page", options=[25, 50, 100], index=1, key="inv_page_size")

    cur_page = int(st.session_state.get("inv_page", 1))
    try:
        details_df, total_matching = query_inventory_details(
            low_stock_threshold=low_thresh,
            departments=filter_tuple[0],
            categories=filter_tuple[1],
            brands=filter_tuple[2],
            distribution_centers=filter_tuple[3],
            status_filter=tuple(inv_status_filter),
            search_text=inv_search,
            sort_by=inv_sort_col,
            sort_dir=inv_sort_dir,
            page=cur_page,
            page_size=inv_page_size,
        )
    except DatabaseQueryError as exc:
        st.error(f"Inventory details query failed: {exc}")
        st.stop()

    total_pages = max(1, math.ceil(total_matching / inv_page_size))
    if cur_page > total_pages:
        cur_page = total_pages
        st.session_state["inv_page"] = cur_page

    with prev_c:
        st.markdown("<div style='height:1.75rem;'></div>", unsafe_allow_html=True)
        if st.button("← Previous", disabled=cur_page <= 1, width="stretch", key="inv_prev"):
            st.session_state["inv_page"] = max(1, cur_page - 1)
            st.rerun()

    with next_c:
        st.markdown("<div style='height:1.75rem;'></div>", unsafe_allow_html=True)
        if st.button("Next →", disabled=cur_page >= total_pages, width="stretch", key="inv_next"):
            st.session_state["inv_page"] = min(total_pages, cur_page + 1)
            st.rerun()

    with info_c:
        start_r = ((cur_page - 1) * inv_page_size) + 1 if total_matching > 0 else 0
        end_r = min(cur_page * inv_page_size, total_matching)
        st.markdown(
            f"""
            <div style="padding-top:1.95rem; text-align:center; font-size:0.84rem; color:#94A3B8; font-variant-numeric:tabular-nums;">
                Page <strong style="color:#F1F5F9;">{cur_page:,}</strong> of
                <strong style="color:#F1F5F9;">{total_pages:,}</strong>
                · Showing {start_r:,}–{end_r:,} of {total_matching:,} products
            </div>
            """,
            unsafe_allow_html=True,
        )

    with exp_c:
        st.markdown("<div style='height:1.75rem;'></div>", unsafe_allow_html=True)
        st.download_button(
            "Export Page CSV",
            data=details_df.to_csv(index=False).encode("utf-8"),
            file_name=f"inventory_details_page_{cur_page}.csv",
            mime="text/csv",
            width="stretch",
            disabled=details_df.empty,
        )

    if details_df.empty:
        render_empty_state(
            "No Matching Products",
            "Adjust your status filter or search query to inspect inventory products.",
        )
    else:
        render_data_table(details_df, height=480)
