"""02 · Data Explorer — Paginated SQL Exploration Workspace for PostgreSQL Gold Schema."""

from __future__ import annotations

import math
from pathlib import Path
import sys
from typing import Any

import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from streamlit_app.components.header import render_page_header  # noqa: E402
from streamlit_app.components.layout import (  # noqa: E402
    render_empty_state,
    render_section_header,
)
from streamlit_app.components.metrics import render_kpi_row  # noqa: E402
from streamlit_app.components.tables import render_data_table  # noqa: E402
from streamlit_app.services.data_service import (  # noqa: E402
    NUMERIC_PG_TYPES,
    TEXT_PG_TYPES,
    get_distinct_column_values,
    get_gold_columns,
    list_gold_objects,
    query_gold_explorer,
)
from streamlit_app.services.database import DatabaseQueryError  # noqa: E402
from streamlit_app.utils.formatting import format_number  # noqa: E402

render_page_header(
    eyebrow="02 · DATA EXPLORER",
    title="Gold Warehouse Explorer",
    subtitle=(
        "Inspect tables and dbt views in the PostgreSQL gold schema using server-side "
        "SQL pagination, parameterized filtering, column projection, and sorting."
    ),
    badge_label="SQL Paginated · Parameterized",
    badge_variant="info",
)

try:
    gold_objects = list_gold_objects()
except DatabaseQueryError as exc:
    st.error(f"Could not discover Gold schema objects: {exc}")
    st.stop()

if gold_objects.empty:
    render_empty_state("No Gold Objects Found", "The gold schema currently has no tables or views.")
    st.stop()

# Build display labels with type & row count
object_names = gold_objects["object_name"].tolist()
object_meta = gold_objects.set_index("object_name").to_dict("index")

col_sel, col_search, col_sort, col_dir = st.columns([1.4, 1.3, 1.0, 0.65], gap="small")

with col_sel:
    selected_obj = st.selectbox(
        "Dataset (gold schema)",
        options=object_names,
        index=object_names.index("vw_orders") if "vw_orders" in object_names else 0,
        format_func=lambda n: (
            f"gold.{n}  ({object_meta[n]['object_type']} · {object_meta[n]['row_count']:,} rows)"
        ),
    )

cols_df = get_gold_columns(selected_obj)
all_columns = cols_df["column_name"].tolist()
col_type_map = dict(zip(cols_df["column_name"], cols_df["data_type"]))

with col_search:
    search_text = st.text_input(
        "Search text columns",
        placeholder="Case-insensitive SQL ILIKE match...",
    )

with col_sort:
    sort_col = st.selectbox("Sort by", options=["(Default Order)"] + all_columns)

with col_dir:
    sort_dir = st.selectbox("Direction", options=["ASC", "DESC"])

# Reset page when dataset or search changes
state_key = f"{selected_obj}|{search_text}"
if st.session_state.get("explorer_state_key") != state_key:
    st.session_state["explorer_state_key"] = state_key
    st.session_state["explorer_page"] = 1

# Dataset summary KPIs
meta_info = object_meta[selected_obj]
render_kpi_row(
    [
        {
            "label": "Selected Object",
            "value": f"gold.{selected_obj}",
            "delta": f"{meta_info['object_type']} in PostgreSQL",
            "accent": "cyan",
        },
        {
            "label": "Total Records",
            "value": format_number(meta_info["row_count"]),
            "delta": "Server-side SQL count",
            "accent": "violet",
        },
        {
            "label": "Columns",
            "value": format_number(meta_info["column_count"]),
            "delta": "Discovered via information_schema",
            "accent": "emerald",
        },
    ]
)

# Column visibility & optional SQL filter builder
with st.expander("Column Selection, Schema Metadata & Value Filters", expanded=False):
    tab_cols, tab_filt, tab_schema = st.tabs(
        ["Visible Columns", "Column Filter", "Schema & Data Types"]
    )
    with tab_cols:
        visible_columns = st.multiselect(
            "Choose columns to display",
            options=all_columns,
            default=all_columns,
        )
        if not visible_columns:
            visible_columns = all_columns

    column_filters: dict[str, Any] = {}
    with tab_filt:
        filter_col = st.selectbox(
            "Filter column",
            options=["(None)"] + all_columns,
            key="explorer_filter_col",
        )
        if filter_col != "(None)":
            dtype = col_type_map[filter_col]
            if dtype in NUMERIC_PG_TYPES:
                f_c1, f_c2 = st.columns(2)
                min_raw = f_c1.text_input(f"Min {filter_col}", placeholder="Optional numeric min")
                max_raw = f_c2.text_input(f"Max {filter_col}", placeholder="Optional numeric max")
                spec: dict[str, Any] = {}
                if min_raw.strip():
                    try:
                        spec["min"] = float(min_raw)
                    except ValueError:
                        st.warning(f"Ignoring invalid numeric min for {filter_col}.")
                if max_raw.strip():
                    try:
                        spec["max"] = float(max_raw)
                    except ValueError:
                        st.warning(f"Ignoring invalid numeric max for {filter_col}.")
                if spec:
                    column_filters[filter_col] = spec
            elif dtype in TEXT_PG_TYPES:
                distinct_vals = get_distinct_column_values(selected_obj, filter_col, limit=40)
                if 0 < len(distinct_vals) <= 30:
                    chosen_vals = st.multiselect(
                        f"Match values in {filter_col}",
                        options=distinct_vals,
                    )
                    if chosen_vals:
                        column_filters[filter_col] = {"values": chosen_vals}
                else:
                    contains_txt = st.text_input(
                        f"{filter_col} contains",
                        placeholder="SQL ILIKE substring...",
                    )
                    if contains_txt.strip():
                        column_filters[filter_col] = {"contains": contains_txt.strip()}
            else:
                contains_txt = st.text_input(
                    f"{filter_col} matches (text cast)",
                    placeholder="e.g. 2022-05",
                )
                if contains_txt.strip():
                    column_filters[filter_col] = {"contains": contains_txt.strip()}

    with tab_schema:
        render_data_table(cols_df, height=260)

# Pagination Controls
page_size_col, prev_col, page_info_col, next_col, dl_col = st.columns(
    [0.9, 0.7, 1.5, 0.7, 1.0], gap="small"
)
with page_size_col:
    page_size = st.selectbox("Rows / page", options=[25, 50, 100, 250], index=1)

current_page = int(st.session_state.get("explorer_page", 1))

try:
    page_df, filtered_total = query_gold_explorer(
        table_name=selected_obj,
        selected_columns=visible_columns,
        search_text=search_text,
        column_filters=column_filters,
        sort_column=None if sort_col == "(Default Order)" else sort_col,
        sort_direction=sort_dir,
        page=current_page,
        page_size=page_size,
    )
except DatabaseQueryError as exc:
    st.error(f"Query failed: {exc}")
    st.stop()

total_pages = max(1, math.ceil(filtered_total / page_size))
if current_page > total_pages:
    current_page = total_pages
    st.session_state["explorer_page"] = current_page

with prev_col:
    st.markdown("<div style='height:1.75rem;'></div>", unsafe_allow_html=True)
    if st.button("← Previous", disabled=current_page <= 1, width="stretch"):
        st.session_state["explorer_page"] = max(1, current_page - 1)
        st.rerun()

with next_col:
    st.markdown("<div style='height:1.75rem;'></div>", unsafe_allow_html=True)
    if st.button("Next →", disabled=current_page >= total_pages, width="stretch"):
        st.session_state["explorer_page"] = min(total_pages, current_page + 1)
        st.rerun()

with page_info_col:
    start_row = ((current_page - 1) * page_size) + 1 if filtered_total > 0 else 0
    end_row = min(current_page * page_size, filtered_total)
    st.markdown(
        f"""
        <div style="padding-top:1.95rem; text-align:center; font-size:0.84rem; color:#94A3B8; font-variant-numeric:tabular-nums;">
            Page <strong style="color:#F1F5F9;">{current_page:,}</strong> of
            <strong style="color:#F1F5F9;">{total_pages:,}</strong>
            · Showing {start_row:,}–{end_row:,} of {filtered_total:,} matching rows
        </div>
        """,
        unsafe_allow_html=True,
    )

with dl_col:
    st.markdown("<div style='height:1.75rem;'></div>", unsafe_allow_html=True)
    st.download_button(
        "Export Page CSV",
        data=page_df.to_csv(index=False).encode("utf-8"),
        file_name=f"gold_{selected_obj}_page_{current_page}.csv",
        mime="text/csv",
        width="stretch",
        disabled=page_df.empty,
    )

render_section_header("Query Results", f"gold.{selected_obj}")
if page_df.empty:
    render_empty_state(
        "No Matching Records",
        "Adjust your search query or active column filters to inspect rows.",
    )
else:
    render_data_table(page_df, height=520)

with st.expander("Gold Schema Object Catalog (All 20 Objects)", expanded=False):
    render_data_table(gold_objects, height=340)
