"""08 · Real-Time Activity — Continuous Simulated Kafka Event Streaming & Monitoring."""

from __future__ import annotations

import html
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
    status_pill_html,
)
from streamlit_app.components.metrics import render_kpi_row  # noqa: E402
from streamlit_app.components.tables import render_data_table  # noqa: E402
from streamlit_app.services.database import DatabaseQueryError  # noqa: E402
from streamlit_app.services.simulator_service import (  # noqa: E402
    SimulationConflictError,
    SimulationValidationError,
    get_simulator_dashboard_snapshot,
    pause_simulator_run,
    resume_simulator_run,
    start_simulator_run,
    stop_simulator_run,
)
from streamlit_app.utils.formatting import (  # noqa: E402
    format_date,
    format_number,
    format_percent,
)

render_page_header(
    eyebrow="DATAFORGE · KAFKA STREAMING",
    title="Real-Time Event Streaming",
    subtitle=(
        "Monitor simulated e-commerce events flowing through Apache Kafka, with live visibility "
        "into Sent, Consumed, and Processed events."
    ),
    badge_label="SIMULATED DATA · LIVE KAFKA BROKER",
    badge_variant="violet",
)

st.info(
    "**Simulated Streaming:** Historical Events are replayed from `silver.events` through the Kafka "
    "broker (`thelook.events.simulated`) into isolated `stream.kafka_simulator_*` tables. They are "
    "not actual live transactions; the Airflow ETL DAG and Gold warehouse tables remain untouched."
)

def _status_variant(status: str) -> str:
    return {
        "running": "success",
        "online": "success",
        "starting": "info",
        "idle": "info",
        "paused": "warning",
        "stopping": "warning",
        "completed": "info",
        "stopped": "info",
        "error": "danger",
        "offline": "danger",
    }.get(status, "info")


def _service_status_summary(hb_row: dict | None) -> tuple[str, str, str | None]:
    """Return (display_label, variant, error_details) from a persisted heartbeat row."""
    if not hb_row or not hb_row.get("alive"):
        raw_status = (hb_row or {}).get("status")
        if raw_status == "error":
            return "Error", "danger", hb_row.get("details")
        return "Offline", "danger", None
    raw_status = str(hb_row.get("status") or "online").lower()
    details = hb_row.get("details")
    return raw_status.capitalize(), _status_variant(raw_status), (
        details if raw_status == "error" else None
    )


try:
    initial_snap = get_simulator_dashboard_snapshot()
except DatabaseQueryError as exc:
    st.error(
        f"Could not load simulator state (read-only query): {exc}. "
        "Ensure PostgreSQL is reachable and simulator tables are initialized "
        "(`python -m depi_project.streaming.common` or start `kafka-simulator`)."
    )
    st.stop()

active_run = initial_snap["active_run"]

# Auto-refresh interval selector (top-level control)
ctrl_hdr_col, refresh_col = st.columns([2.8, 1.2], gap="small")
with ctrl_hdr_col:
    st.caption(
        "Dashboard telemetry refreshes via read-only SELECT queries; background Kafka "
        "processes run independently of Streamlit reruns."
    )
with refresh_col:
    refresh_choice = st.selectbox(
        "Live Telemetry Refresh",
        options=["Every 2s", "Every 5s", "Off"],
        index=0,
        key="sim_refresh_interval",
    )

render_section_header(
    "Simulator Controls",
    "Continuous streaming controls persisted to PostgreSQL for the independent controller",
)

with st.container(border=True):
    resume_ckpt = st.checkbox(
        "Continue from last saved checkpoint when starting a new session",
        value=initial_snap["last_checkpoint"] is not None,
        disabled=initial_snap["last_checkpoint"] is None or active_run is not None,
        key="sim_resume_ckpt_checkbox",
    )

    b1, b2, b3, b4 = st.columns(4, gap="small")
    has_active = active_run is not None
    cur_status = active_run["status"] if active_run else "idle"

    with b1:
        if st.button(
            "▶ Start",
            type="primary",
            width="stretch",
            disabled=has_active,
            key="sim_btn_start",
        ):
            try:
                start_simulator_run(resume_from_last_checkpoint=resume_ckpt)
                st.toast("Continuous simulation started.", icon="✅")
                st.rerun()
            except (SimulationConflictError, SimulationValidationError, DatabaseQueryError) as exc:
                st.error(str(exc))

    with b2:
        if st.button(
            "⏸ Pause",
            width="stretch",
            disabled=cur_status not in ("starting", "running"),
            key="sim_btn_pause",
        ):
            try:
                pause_simulator_run(active_run["simulation_id"] if active_run else None)
                st.toast("Pause signal sent.", icon="⏸️")
                st.rerun()
            except (SimulationValidationError, DatabaseQueryError) as exc:
                st.error(str(exc))

    with b3:
        if st.button(
            "⏯ Resume",
            width="stretch",
            disabled=cur_status != "paused",
            key="sim_btn_resume",
        ):
            try:
                resume_simulator_run(active_run["simulation_id"] if active_run else None)
                st.toast("Resume signal sent.", icon="▶️")
                st.rerun()
            except (SimulationValidationError, DatabaseQueryError) as exc:
                st.error(str(exc))

    with b4:
        if st.button(
            "⏹ Stop",
            width="stretch",
            disabled=not has_active,
            key="sim_btn_stop",
        ):
            try:
                stop_simulator_run(active_run["simulation_id"] if active_run else None)
                st.toast("Stop signal sent.", icon="⏹️")
                st.rerun()
            except (SimulationValidationError, DatabaseQueryError) as exc:
                st.error(str(exc))


run_every_sec = {"Every 2s": 2, "Every 5s": 5, "Off": None}[refresh_choice]


@st.fragment(run_every=run_every_sec)
def render_live_telemetry_fragment() -> None:
    """Auto-refreshing telemetry fragment displaying status, KPIs, and charts."""
    try:
        snap = get_simulator_dashboard_snapshot()
    except DatabaseQueryError as exc:
        st.error(f"Telemetry refresh error: {exc}")
        return

    heartbeats = snap["heartbeats"]
    ctrl_hb = heartbeats.get("simulator_controller")
    cons_hb = heartbeats.get("simulator_consumer")
    ctrl_lbl, ctrl_var, ctrl_err = _service_status_summary(ctrl_hb)
    cons_lbl, cons_var, cons_err = _service_status_summary(cons_hb)

    svc_c1, svc_c2 = st.columns(2, gap="small")
    with svc_c1:
        st.markdown(
            status_pill_html(f"Producer / Controller · {ctrl_lbl}", ctrl_var),
            unsafe_allow_html=True,
        )
    with svc_c2:
        st.markdown(
            status_pill_html(f"Consumer · {cons_lbl}", cons_var),
            unsafe_allow_html=True,
        )

    if not (ctrl_hb or {}).get("alive") or not (cons_hb or {}).get("alive"):
        st.warning(
            "One or more background streaming services are offline. Start them via Docker Compose "
            "(`docker compose -f airflow/docker-compose.yaml up -d kafka-simulator kafka-consumer`)."
        )
    if ctrl_err:
        st.error(f"Producer / Controller error: {ctrl_err}")
    if cons_err:
        st.error(f"Consumer error: {cons_err}")

    run = snap["latest_run"]
    all_c = snap["all_counts"]
    run_c = snap["run_counts"]

    render_section_header(
        "Simulation Status & Overall Progress",
        f"Topic: {snap['topic']} · Consumer Group: {snap['consumer_group']}",
    )

    if run is None:
        render_empty_state(
            "No Simulation Runs Yet",
            "Click Start above to begin streaming historical silver.events continuously through Kafka.",
        )
    else:
        st_name = str(run["status"])
        pill_html = status_pill_html(st_name.upper(), _status_variant(st_name))
        start_lbl = format_date(run.get("started_at"))
        last_pub_lbl = format_date(snap.get("last_published_at"))
        last_cons_lbl = format_date(snap.get("last_consumed_at"))
        last_proc = snap.get("last_processed_event")
        if last_proc:
            last_proc_lbl = (
                f"#{last_proc.get('event_id')} ({last_proc.get('event_type') or 'event'}) "
                f"at {format_date(last_proc.get('processed_at'))}"
            )
        else:
            last_proc_lbl = "None yet"
        ckpt_id = run.get("last_event_id")
        ckpt_ts = format_date(run.get("last_created_at"))
        ckpt_lbl = f"ID {ckpt_id} ({ckpt_ts})" if ckpt_id else "Start of dataset"
        pct_val = snap["overall_progress_pct"]
        rem_n = snap["events_remaining"]
        total_n = snap["total_source_events"]

        st.markdown(
            f"""
            <div class="surface-card">
                <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:0.5rem; margin-bottom:0.8rem;">
                    <div>
                        <span style="font-family:var(--font-mono); font-size:0.75rem; color:#94A3B8;">SIMULATION ID: {html.escape(str(run['simulation_id']))}</span>
                    </div>
                    {pill_html}
                </div>
                <div style="display:grid; grid-template-columns:repeat(4, minmax(0, 1fr)); gap:0.75rem; margin-bottom:0.75rem;">
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Start Time</div>
                        <div style="font-size:0.95rem; font-weight:600; color:#F1F5F9;">{html.escape(start_lbl)}</div>
                    </div>
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Last Publish Time</div>
                        <div style="font-size:0.95rem; font-weight:600; color:#22D3EE;">{html.escape(last_pub_lbl)}</div>
                    </div>
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Last Consume Time</div>
                        <div style="font-size:0.95rem; font-weight:600; color:#A78BFA;">{html.escape(last_cons_lbl)}</div>
                    </div>
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Overall Progress</div>
                        <div style="font-size:0.95rem; font-weight:600; color:#10B981;">{pct_val:.2f}% ({rem_n:,} left)</div>
                    </div>
                </div>
                <div style="display:grid; grid-template-columns:repeat(2, minmax(0, 1fr)); gap:0.75rem;">
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Current Checkpoint</div>
                        <div style="font-size:0.9rem; font-weight:600; color:#C4B5FD;">{html.escape(ckpt_lbl)}</div>
                    </div>
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Last Processed Event</div>
                        <div style="font-size:0.9rem; font-weight:600; color:#34D399;">{html.escape(last_proc_lbl)}</div>
                    </div>
                </div>
                <div style="margin-top:0.85rem; font-size:0.84rem; color:#CBD5E1;">
                    Current Session Pipeline:
                    Sent <strong>{run_c['total_sent_records']:,}</strong> →
                    Consumed <strong>{run_c['total_consumed_records']:,}</strong> →
                    Processed <strong>{run_c['total_processed_records']:,}</strong>
                    (In-flight: {run_c['in_flight_records']:,}, Errors: {run_c['total_failed_records']:,})
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        st.progress(
            min(1.0, max(0.0, pct_val / 100.0)),
            text=f"Dataset Replay Progress: {total_n - rem_n:,} / {total_n:,} events ({pct_val:.2f}%)",
        )
        if run.get("error_message"):
            st.error(f"Run error: {run['error_message']}")

    render_section_header(
        "Streaming Metrics",
        "Cumulative totals across simulated sessions (distinct Sent, Consumed, Processed, and Error stages)",
    )
    sr = snap["success_rate_pct"]
    sr_str = format_percent(sr, 2) if sr is not None else "—"
    sr_delta = (
        f"{all_c['total_failed_records']:,} failed of {all_c['total_consumed_records']:,} consumed"
        if all_c["total_consumed_records"] > 0
        else "Awaiting consumed messages"
    )

    render_kpi_row(
        [
            {
                "label": "Messages Published",
                "value": format_number(all_c["total_sent_records"]),
                "delta": f"{all_c['in_flight_records']:,} awaiting consumer",
                "accent": "cyan",
            },
            {
                "label": "Messages Consumed",
                "value": format_number(all_c["total_consumed_records"]),
                "delta": "Received from Kafka broker",
                "accent": "violet",
            },
            {
                "label": "Messages Processed",
                "value": format_number(all_c["total_processed_records"]),
                "delta": "Validated & persisted to DB",
                "accent": "emerald",
            },
            {
                "label": "Processing Errors",
                "value": format_number(all_c["total_failed_records"]),
                "delta": f"Success rate: {sr_str}",
                "accent": "amber",
            },
            {
                "label": "Events Remaining",
                "value": format_number(snap["events_remaining"]),
                "delta": f"of {format_number(snap['total_source_events'])} total",
                "accent": "amber",
            },
            {
                "label": "Events / Minute",
                "value": format_number(snap["events_per_minute"]),
                "delta": f"5-min avg: {snap['avg_epm_5m']:.1f} ev/min ({sr_delta})",
                "accent": "cyan",
            },
        ]
    )

    st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)

    v1, v2 = st.columns([1.3, 1.0], gap="medium")
    with v1:
        render_chart_header(
            "Processed Events Over Time (Last 60 Minutes)",
            "Simulated stream processing throughput bucketed by minute",
        )
        tl = snap["timeline_df"]
        if tl.empty:
            render_empty_state(
                "No Recent Throughput",
                "Start the simulator to observe minute-by-minute event processing.",
            )
        else:
            fig_tl = go.Figure(
                data=[
                    go.Scatter(
                        x=tl["minute_bucket"],
                        y=tl["processed_events"],
                        mode="lines+markers",
                        name="Processed Events",
                        line=dict(color=PALETTE[0], width=2.4),
                        fill="tozeroy",
                        fillcolor="rgba(34, 211, 238, 0.1)",
                    )
                ]
            )
            style_plotly_figure(
                fig_tl, height=340, x_title="Processing Time (UTC)", y_title="Events", show_legend=False
            )
            st.plotly_chart(fig_tl, width="stretch")

    with v2:
        render_chart_header(
            "Simulated Event Type Distribution",
            "Breakdown of processed simulated events by event_type",
        )
        et = snap["event_type_df"]
        if et.empty:
            render_empty_state("No Event Types", "No simulated events recorded yet.")
        else:
            fig_et = px.bar(
                et.sort_values("processed_events", ascending=True),
                x="processed_events",
                y="event_type",
                orientation="h",
                color="event_type",
                color_discrete_sequence=PALETTE,
                text="processed_events",
            )
            fig_et.update_traces(texttemplate="%{text:,}", textposition="outside", showlegend=False)
            style_plotly_figure(
                fig_et, height=340, x_title="Processed Events", y_title=None, show_legend=False
            )
            st.plotly_chart(fig_et, width="stretch")

    render_chart_header(
        "Simulated Hourly Activity (Historical Event Hours)",
        "Aggregated in stream.kafka_simulator_hourly using original historical timestamps",
    )
    hr = snap["hourly_df"]
    if hr.empty:
        render_empty_state(
            "No Hourly Aggregates Yet",
            "Processed simulated events will populate hourly activity across event hours 0–23.",
        )
    else:
        fig_hr = px.bar(
            hr,
            x="hour",
            y="event_count",
            color="event_type",
            barmode="stack",
            color_discrete_sequence=PALETTE,
        )
        style_plotly_figure(fig_hr, height=340, x_title="Event Hour of Day (UTC)", y_title="Event Count")
        st.plotly_chart(fig_hr, width="stretch")

    t1, t2 = st.columns([1.45, 1.0], gap="medium")
    with t1:
        render_section_header(
            "Latest Events",
            "Most recent 50 events with historical event_timestamp, published_at, and consumed_at",
        )
        if snap["latest_events_df"].empty:
            render_empty_state("No Tracked Messages", "No simulated messages have been published yet.")
        else:
            render_data_table(snap["latest_events_df"], height=360)

    with t2:
        render_section_header("Recent Simulation Runs", "Audit history from stream.kafka_simulator_runs")
        if snap["recent_runs"].empty:
            render_empty_state("No Run History", "No simulation runs recorded yet.")
        else:
            render_data_table(snap["recent_runs"], height=360)

    render_section_header("Recent Errors", "Failed simulator events recorded by the consumer")
    if snap["recent_errors"].empty:
        st.caption("No failed events recorded.")
    else:
        render_data_table(snap["recent_errors"], height=220)


render_live_telemetry_fragment()
