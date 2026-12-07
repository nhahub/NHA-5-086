"""Streamlit service layer for continuous Kafka Event Simulator control and telemetry."""

from __future__ import annotations

from pathlib import Path
import sys
from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from depi_project.streaming.common import (  # noqa: E402
    SIMULATOR_CONSUMER_GROUP,
    SIMULATOR_TOPIC,
    SIM_AGG,
    SIM_MESSAGES,
    SRC,
    ensure_simulator_objects,
)
from depi_project.streaming.simulator_state import (  # noqa: E402
    SimulationConflictError,
    SimulationValidationError,
    get_active_simulation,
    get_last_simulator_checkpoint,
    get_latest_simulation,
    get_recent_simulator_errors,
    get_service_heartbeats,
    get_simulation_message_counts,
    list_recent_simulations,
    request_pause_simulation,
    request_resume_simulation,
    request_start_simulation,
    request_stop_simulation,
)
from streamlit_app.services.database import DatabaseQueryError, get_db_engine  # noqa: E402


def ensure_simulator_schema() -> None:
    """Ensure simulator tracking tables exist in the stream schema."""
    try:
        ensure_simulator_objects(get_db_engine())
    except Exception as exc:
        raise DatabaseQueryError(f"Failed to initialize simulator tables: {exc}") from exc


def start_simulator_run(resume_from_last_checkpoint: bool = False) -> dict[str, Any]:
    """Start a continuous simulator run via PostgreSQL command state."""
    return request_start_simulation(
        get_db_engine(),
        resume_from_last_checkpoint=resume_from_last_checkpoint,
    )


def pause_simulator_run(simulation_id: str | None = None) -> dict[str, Any]:
    return request_pause_simulation(get_db_engine(), simulation_id=simulation_id)


def resume_simulator_run(simulation_id: str | None = None) -> dict[str, Any]:
    return request_resume_simulation(get_db_engine(), simulation_id=simulation_id)


def stop_simulator_run(simulation_id: str | None = None) -> dict[str, Any]:
    return request_stop_simulation(get_db_engine(), simulation_id=simulation_id)


def get_simulator_dashboard_snapshot() -> dict[str, Any]:
    """Fetch current simulator run, service heartbeats, KPIs, and visualizations.

    Read-only: only issues SELECT queries. Schema initialization is handled
    separately by ensure_simulator_schema() / CLI initialization and must
    never run during dashboard loads or refreshes.
    """
    try:
        engine = get_db_engine()

        active = get_active_simulation(engine)
        latest = active or get_latest_simulation(engine)
        heartbeats = get_service_heartbeats(engine)
        last_ckpt = get_last_simulator_checkpoint(engine)
        recent_runs = list_recent_simulations(engine, limit=10)
        recent_errors = get_recent_simulator_errors(engine, limit=20)

        all_counts = get_simulation_message_counts(engine, simulation_id=None)
        run_counts = (
            get_simulation_message_counts(engine, simulation_id=latest["simulation_id"])
            if latest
            else all_counts
        )

        with engine.connect() as conn:
            total_source_events = int(
                conn.execute(
                    text(f"SELECT COUNT(*)::bigint FROM {SRC} WHERE created_at IS NOT NULL")
                ).scalar()
                or 0
            )

            ckpt_for_remaining = None
            if (
                latest
                and latest.get("last_created_at") is not None
                and latest.get("last_event_id") is not None
            ):
                ckpt_for_remaining = (latest["last_created_at"], str(latest["last_event_id"]))
            elif last_ckpt is not None:
                ckpt_for_remaining = last_ckpt

            if ckpt_for_remaining is not None:
                events_remaining = int(
                    conn.execute(
                        text(f"""
                            SELECT COUNT(*)::bigint
                            FROM {SRC}
                            WHERE created_at IS NOT NULL
                              AND (created_at, id) > (:ts, :id)
                        """),
                        {"ts": ckpt_for_remaining[0], "id": ckpt_for_remaining[1]},
                    ).scalar()
                    or 0
                )
            else:
                events_remaining = total_source_events

            epm_row = conn.execute(
                text(f"""
                    SELECT
                        COUNT(*) FILTER (WHERE processed_at >= NOW() - INTERVAL '60 seconds')::bigint AS events_last_min,
                        COUNT(*) FILTER (WHERE processed_at >= NOW() - INTERVAL '5 minutes')::bigint AS events_last_5m,
                        MAX(COALESCE(published_at, sent_at)) AS last_published_at,
                        MAX(consumed_at) AS last_consumed_at,
                        MAX(processed_at) AS last_processed_at
                    FROM {SIM_MESSAGES}
                """)
            ).first()
            events_last_min = int(epm_row[0] or 0) if epm_row else 0
            events_last_5m = int(epm_row[1] or 0) if epm_row else 0
            last_published_at = epm_row[2] if epm_row else None
            last_consumed_at = epm_row[3] if epm_row else None
            last_processed_at = epm_row[4] if epm_row else None

            last_proc_row = conn.execute(
                text(f"""
                    SELECT event_id, event_type, processed_at
                    FROM {SIM_MESSAGES}
                    WHERE status = 'processed'
                    ORDER BY processed_at DESC NULLS LAST
                    LIMIT 1
                """)
            ).first()
            last_processed_event = (
                dict(last_proc_row._mapping) if last_proc_row is not None else None
            )

            timeline_df = pd.read_sql(
                text(f"""
                    SELECT
                        DATE_TRUNC('minute', processed_at) AS minute_bucket,
                        COUNT(*)::bigint AS processed_events
                    FROM {SIM_MESSAGES}
                    WHERE status = 'processed'
                      AND processed_at >= NOW() - INTERVAL '60 minutes'
                    GROUP BY 1
                    ORDER BY 1
                """),
                conn,
            )

            event_type_df = pd.read_sql(
                text(f"""
                    SELECT
                        COALESCE(event_type, 'Unknown') AS event_type,
                        COUNT(*) FILTER (WHERE status = 'processed')::bigint AS processed_events,
                        COUNT(*)::bigint AS total_sent
                    FROM {SIM_MESSAGES}
                    GROUP BY 1
                    ORDER BY total_sent DESC
                """),
                conn,
            )

            hourly_df = pd.read_sql(
                text(f"""
                    SELECT
                        sh.hour::int AS hour,
                        ep.event_type,
                        SUM(sh.event_count)::bigint AS event_count
                    FROM {SIM_AGG} sh
                    JOIN gold.dim_event_profile ep ON ep.event_profile_key = sh.event_profile_key
                    GROUP BY sh.hour, ep.event_type
                    ORDER BY sh.hour, ep.event_type
                """),
                conn,
            )

            latest_events_df = pd.read_sql(
                text(f"""
                    SELECT
                        simulation_id,
                        event_id,
                        event_type,
                        status,
                        COALESCE(event_timestamp, event_created_at) AS event_timestamp,
                        COALESCE(published_at, sent_at) AS published_at,
                        consumed_at,
                        processed_at,
                        kafka_partition,
                        kafka_offset
                    FROM {SIM_MESSAGES}
                    ORDER BY COALESCE(processed_at, consumed_at, published_at, sent_at) DESC
                    LIMIT 50
                """),
                conn,
            )
    except DatabaseQueryError:
        raise
    except SQLAlchemyError as exc:
        raise DatabaseQueryError(f"Failed to read simulator telemetry: {exc}") from exc
    except Exception as exc:
        raise DatabaseQueryError(f"Unexpected simulator telemetry error: {exc}") from exc

    consumed_total = all_counts["total_consumed_records"]
    processed_total = all_counts["total_processed_records"]
    success_rate: float | None = (
        (processed_total / consumed_total) * 100.0 if consumed_total > 0 else None
    )

    replayed_in_dataset = max(0, total_source_events - events_remaining)
    overall_progress_pct = (
        min(100.0, (replayed_in_dataset / total_source_events) * 100.0)
        if total_source_events > 0
        else 0.0
    )

    return {
        "topic": SIMULATOR_TOPIC,
        "consumer_group": SIMULATOR_CONSUMER_GROUP,
        "active_run": active,
        "latest_run": latest,
        "heartbeats": heartbeats,
        "last_checkpoint": last_ckpt,
        "recent_runs": recent_runs,
        "recent_errors": recent_errors,
        "all_counts": all_counts,
        "run_counts": run_counts,
        "total_source_events": total_source_events,
        "events_remaining": events_remaining,
        "overall_progress_pct": overall_progress_pct,
        "events_per_minute": events_last_min,
        "avg_epm_5m": round(events_last_5m / 5.0, 1),
        "last_published_at": last_published_at,
        "last_consumed_at": last_consumed_at,
        "last_processed_at": last_processed_at,
        "last_processed_event": last_processed_event,
        "success_rate_pct": success_rate,
        "timeline_df": timeline_df,
        "event_type_df": event_type_df,
        "hourly_df": hourly_df,
        "latest_events_df": latest_events_df,
    }


__all__ = [
    "SimulationConflictError",
    "SimulationValidationError",
    "ensure_simulator_schema",
    "get_simulator_dashboard_snapshot",
    "pause_simulator_run",
    "resume_simulator_run",
    "start_simulator_run",
    "stop_simulator_run",
]
