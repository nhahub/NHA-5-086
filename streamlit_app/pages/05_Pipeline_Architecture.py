"""05 · Pipeline Architecture — End-to-End Medallion, Streaming, dbt & ML Topology."""

from __future__ import annotations

from pathlib import Path
import sys

import plotly.graph_objects as go
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from streamlit_app.components.charts import render_chart_header  # noqa: E402
from streamlit_app.components.header import render_page_header  # noqa: E402
from streamlit_app.components.layout import render_section_header  # noqa: E402
from streamlit_app.components.tables import render_data_table  # noqa: E402
from streamlit_app.services.airflow_service import get_warehouse_inventory_and_freshness  # noqa: E402

render_page_header(
    eyebrow="05 · PIPELINE ARCHITECTURE",
    title="Medallion & Streaming Architecture",
    subtitle=(
        "Interactive topology of the DEPI data platform — from raw PostgreSQL Bronze tables "
        "through Parquet staging, Silver incremental loading, Gold Galaxy Schema, dbt marts, "
        "Kafka streaming, and ML inference."
    ),
    badge_label="PostgreSQL · Airflow · dbt · Kafka",
    badge_variant="info",
)

# ---------------------------------------------------------------------------
# INTERACTIVE ARCHITECTURE FLOW DIAGRAM (Plotly Sankey / Layered Flow)
# ---------------------------------------------------------------------------
render_chart_header(
    "Data Lineage & Execution Flow",
    "Hover over nodes and links to inspect layer responsibilities and storage engines",
)

nodes = [
    "Source Data & Bronze Schema\n(PostgreSQL · 7 raw tables)",       # 0
    "Cleaning Notebooks + Validation\n(Python · Pandas · Papermill)",  # 1
    "Parquet Staging\n(cleaned_data/*.parquet)",                      # 2
    "Silver Schema\n(PostgreSQL · 7 incremental tables)",             # 3
    "Kafka Streaming Branch\n(Apache Kafka · thelook.events)",        # 4
    "Gold Galaxy Schema\n(PostgreSQL · 6 Dims · 3 Facts · 1 Stream)", # 5
    "dbt Analytics Marts\n(depi_analytics_new · 10 SQL views)",       # 6
    "Business Intelligence\n(Project Genesis Dashboards)",            # 7
    "Machine Learning Studio\n(Churn · Forecast · K-Means)",          # 8
]

node_colors = [
    "#94A3B8",  # Bronze/Source
    "#38BDF8",  # Notebooks
    "#22D3EE",  # Parquet
    "#818CF8",  # Silver
    "#F59E0B",  # Kafka
    "#10B981",  # Gold
    "#8B5CF6",  # dbt
    "#22D3EE",  # BI
    "#C084FC",  # ML
]

fig_arch = go.Figure(
    data=[
        go.Sankey(
            arrangement="snap",
            node=dict(
                pad=22,
                thickness=22,
                line=dict(color="rgba(255,255,255,0.18)", width=1),
                label=nodes,
                color=node_colors,
            ),
            link=dict(
                source=[0, 1, 2, 3, 3, 4, 5, 5, 6, 6],
                target=[1, 2, 3, 5, 4, 5, 6, 8, 7, 8],
                value=[10, 10, 10, 8, 2, 2, 6, 4, 5, 2],
                color=[
                    "rgba(56, 189, 248, 0.25)",
                    "rgba(34, 211, 238, 0.25)",
                    "rgba(129, 140, 248, 0.25)",
                    "rgba(16, 185, 129, 0.3)",
                    "rgba(245, 158, 11, 0.28)",
                    "rgba(245, 158, 11, 0.28)",
                    "rgba(139, 92, 246, 0.28)",
                    "rgba(192, 132, 252, 0.25)",
                    "rgba(34, 211, 238, 0.28)",
                    "rgba(192, 132, 252, 0.22)",
                ],
                label=[
                    "load_table('bronze', table)",
                    "Cleaned typed output",
                    "High-water mark PK append",
                    "sql/gold/galaxy_schema_etl.sql",
                    "producer.py -> Kafka topic",
                    "consumer.py -> fact_stream_events_hourly",
                    "dbt view materialization",
                    "gold.loader.load_ml_datasets()",
                    "SQL Views -> Dashboards",
                    "Feature engineering & scoring",
                ],
            ),
        )
    ]
)
fig_arch.update_layout(
    paper_bgcolor="rgba(14, 18, 26, 0.0)",
    plot_bgcolor="rgba(14, 18, 26, 0.0)",
    font=dict(
        family="Inter, -apple-system, sans-serif",
        size=12,
        color="#E2E8F0",
    ),
    height=420,
    margin=dict(l=16, r=16, t=20, b=16),
)
st.plotly_chart(fig_arch, width="stretch")

# ---------------------------------------------------------------------------
# LAYER RESPONSIBILITY MATRIX
# ---------------------------------------------------------------------------
render_section_header("Layer Responsibilities & Technology Stack", "Verified from repository source")

c1, c2, c3 = st.columns(3, gap="medium")
with c1:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 01 · INGESTION &amp; BRONZE</div>
            <div class="arch-layer-title">Raw Operational Landing</div>
            <div class="arch-layer-tech">PostgreSQL · bronze schema · depi_project.etl.bronze</div>
            <div class="arch-layer-desc">
                Faithful copy of source e-commerce tables: <code>users</code>, <code>orders</code>,
                <code>order_items</code>, <code>products</code>, <code>inventory_items</code>,
                <code>distribution_centers</code>, and <code>events</code>. Never mutated in place.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with c2:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 02 · CLEANING &amp; PARQUET</div>
            <div class="arch-layer-title">Notebooks, Validation &amp; Staging</div>
            <div class="arch-layer-tech">Airflow · Papermill · Pandas · PyArrow · Parquet</div>
            <div class="arch-layer-desc">
                DAG <code>depi_notebooks_to_silver</code> executes 7 cleaning notebooks daily at 02:00 Cairo time,
                runs <code>check.py</code> quality checks, and writes replayable <code>cleaned_data/*.parquet</code> files.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with c3:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 03 · SILVER</div>
            <div class="arch-layer-title">Conformed Incremental Tables</div>
            <div class="arch-layer-tech">PostgreSQL · silver schema · etl.silver.load_script</div>
            <div class="arch-layer-desc">
                Deduplicates on primary key and appends only rows strictly above <code>MAX(pk)</code> inside
                atomic transactions, preserving idempotency across re-runs.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

st.markdown("<div style='height:0.85rem;'></div>", unsafe_allow_html=True)

c4, c5, c6 = st.columns(3, gap="medium")
with c4:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 04 · GOLD GALAXY SCHEMA</div>
            <div class="arch-layer-title">Dimensional Warehouse</div>
            <div class="arch-layer-tech">PostgreSQL · gold schema · sql/gold/galaxy_schema_etl.sql</div>
            <div class="arch-layer-desc">
                Conformed dimensions (<code>dim_date</code>, <code>dim_user</code>, <code>dim_product</code>,
                <code>dim_location</code>, <code>dim_distribution_center</code>, <code>dim_event_profile</code>)
                shared by <code>fact_sales</code>, <code>fact_inventory</code>, and <code>fact_events</code>.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with c5:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 05 · STREAMING &amp; DBT MARTS</div>
            <div class="arch-layer-title">Kafka Micro-Batch &amp; Analytics Views</div>
            <div class="arch-layer-tech">Apache Kafka 3.9 · stream.state · dbt (depi_analytics_new)</div>
            <div class="arch-layer-desc">
                Kafka producer replays <code>silver.events</code> and the consumer upserts hourly counts into
                <code>gold.fact_stream_events_hourly</code>. dbt materializes 10 curated analytical views in <code>gold</code>.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with c6:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 06 · CONSUMPTION &amp; ML</div>
            <div class="arch-layer-title">BI Studio &amp; Saved ML Pipelines</div>
            <div class="arch-layer-tech">Streamlit · Plotly · scikit-learn · MLflow · skops/joblib</div>
            <div class="arch-layer-desc">
                <code>depi_project.etl.gold.load_ml_datasets()</code> feeds Churn Classification (Logistic Regression),
                Monthly Revenue &amp; Profit Forecasting (LR + RF), and RFM K-Means Segmentation (K=4).
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

# Live schema summary table
render_section_header("Live Warehouse Layer Footprint", "Verified row counts per schema")
inv_payload = get_warehouse_inventory_and_freshness()
if inv_payload.get("health", {}).get("connected") and not inv_payload["inventory"].empty:
    inv_df = inv_payload["inventory"]
    summary = (
        inv_df.groupby(["schema", "object_type"])
        .agg(objects=("object_name", "count"), total_rows=("row_count", "sum"))
        .reset_index()
        .sort_values(["schema", "object_type"])
    )
    render_data_table(summary, height="auto")
