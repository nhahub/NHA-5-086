"""09 · Data Quality Monitor — schema-backed, read-only Silver/Gold checks."""

from pathlib import Path
import sys

import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from streamlit_app.components.header import render_page_header  # noqa: E402
from streamlit_app.components.layout import render_empty_state, render_section_header  # noqa: E402
from streamlit_app.services.database import DatabaseQueryError  # noqa: E402
from streamlit_app.services.monitoring_service import get_layer_catalog, scan_table_quality  # noqa: E402

render_page_header(
    eyebrow="DATAFORGE · DATA QUALITY",
    title="Data Quality Monitor",
    subtitle="Read-only checks against live Silver and Gold PostgreSQL tables and their declared keys.",
    badge_label="PostgreSQL · Read-Only",
    badge_variant="info",
)

try:
    catalog = get_layer_catalog()
except DatabaseQueryError as exc:
    st.error(f"Could not inspect the PostgreSQL schema: {exc}")
    st.stop()

objects = catalog["objects"]
tables = objects[
    objects["schema_name"].isin(["silver", "gold"])
    & objects["object_type"].isin(["Table", "Partitioned table"])
].copy()
if tables.empty:
    render_empty_state("No Silver or Gold tables", "The live database did not expose any base tables in these schemas.")
    st.stop()

summary_cols = st.columns(3)
summary_cols[0].metric("Base tables", len(tables))
summary_cols[1].metric("Silver tables", int((tables["schema_name"] == "silver").sum()))
summary_cols[2].metric("Gold tables", int((tables["schema_name"] == "gold").sum()))

render_section_header("Live table inventory", "Row estimates are PostgreSQL catalog estimates; exact counts are run on demand below.")
inventory = tables[["schema_name", "object_name", "estimated_rows", "total_bytes"]].rename(
    columns={"schema_name": "schema", "object_name": "table", "estimated_rows": "estimated rows", "total_bytes": "storage bytes"}
)
st.dataframe(inventory, width="stretch", hide_index=True)

render_section_header("Exact checks", "Select one table to run an exact row count and one aggregate NULL scan.")
schemas = sorted(tables["schema_name"].unique().tolist())
left, right = st.columns([1, 2], gap="medium")
with left:
    selected_schema = st.selectbox("Layer", schemas, key="quality_schema")
schema_tables = sorted(tables.loc[tables["schema_name"] == selected_schema, "object_name"].tolist())
with right:
    selected_table = st.selectbox("Table", schema_tables, key="quality_table")

selection = f"{selected_schema}.{selected_table}"
if st.button("Run exact quality checks", type="primary", key="run_quality_scan"):
    try:
        with st.spinner(f"Checking {selection}…"):
            st.session_state["quality_result"] = scan_table_quality(selected_schema, selected_table)
            st.session_state["quality_selection"] = selection
    except (DatabaseQueryError, ValueError) as exc:
        st.error(f"Quality checks could not be completed: {exc}")

if st.session_state.get("quality_selection") == selection:
    result = st.session_state["quality_result"]
    metric_cols = st.columns(4)
    metric_cols[0].metric("Exact records", f"{result['total_rows']:,}")
    metric_cols[1].metric("Quality score", f"{result['score']}%" if result["score"] is not None else "Unknown")
    metric_cols[2].metric("Failed checks", result["failed"])
    metric_cols[3].metric("Warnings", result["warnings"])

    if result["status"] == "PASS":
        st.success(f"{selection} passed the checks supported by its live schema.")
    elif result["status"] == "FAIL":
        st.error(f"{selection} has one or more schema or data violations.")
    else:
        st.warning(f"{selection} has review warnings or checks that could not be proven.")

    render_section_header("Check results", "Primary, unique, and foreign-key constraints are checked through PostgreSQL's validated constraint metadata.")
    st.dataframe(result["checks"], width="stretch", hide_index=True)
    render_section_header("NULL values", "Nullable-column NULLs are surfaced as warnings; NOT NULL violations fail the check.")
    if result["nulls"].empty:
        render_empty_state("No NULL values found", f"No NULLs were found in the columns of {selection}.")
    else:
        st.dataframe(result["nulls"], width="stretch", hide_index=True)
else:
    st.info("Choose a table and run checks to load exact counts and NULL diagnostics. No source data is changed.")

with st.expander("Scoring and scan notes"):
    st.markdown(
        "- The score is the percentage of performed schema-contract checks that pass. "
        "Nullable fields containing NULL are warnings, not schema violations.\n"
        "- Validated PostgreSQL primary/unique/foreign-key constraints are used as the uniqueness and orphan proof; "
        "this avoids repeating full-table scans for guarantees the database already enforces.\n"
        "- Exact record counts and column NULL counts are computed only for the selected table and cached for five minutes."
    )
