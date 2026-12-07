"""Persistent state, command queue, heartbeat, and telemetry helpers for the Kafka Simulator."""

from __future__ import annotations

from datetime import datetime, timezone
import os
import socket
from typing import Any
import uuid

import pandas as pd
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from depi_project.streaming.common import (
    SIM_HEARTBEATS,
    SIM_MESSAGES,
    SIM_RUNS,
    run_with_deadlock_retry,
)

ACTIVE_STATUSES = ("starting", "running", "paused", "stopping")
HEARTBEAT_TTL_SECONDS = 15.0


class SimulationConflictError(RuntimeError):
    """Raised when attempting to start a simulation while another is active."""


class SimulationValidationError(ValueError):
    """Raised when simulation control parameters are invalid."""


def _row_to_dict(row) -> dict[str, Any] | None:
    return dict(row._mapping) if row is not None else None


def get_active_simulation(engine) -> dict[str, Any] | None:
    """Return the currently active simulation run, if any."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"""
                SELECT *
                FROM {SIM_RUNS}
                WHERE status IN ('starting', 'running', 'paused', 'stopping')
                ORDER BY updated_at DESC
                LIMIT 1
            """)
        ).first()
    return _row_to_dict(row)


def get_latest_simulation(engine) -> dict[str, Any] | None:
    """Return the most recent simulation run (active or finished)."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"""
                SELECT *
                FROM {SIM_RUNS}
                ORDER BY COALESCE(started_at, updated_at) DESC, updated_at DESC
                LIMIT 1
            """)
        ).first()
    return _row_to_dict(row)


def get_simulation_by_id(engine, simulation_id: str) -> dict[str, Any] | None:
    """Fetch a single simulation run by simulation_id."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"SELECT * FROM {SIM_RUNS} WHERE simulation_id = :sid"),
            {"sid": simulation_id},
        ).first()
    return _row_to_dict(row)


def get_last_simulator_checkpoint(engine) -> tuple[Any, str] | None:
    """Return the last published (created_at, event_id) checkpoint across simulator runs."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"""
                SELECT last_created_at, last_event_id
                FROM {SIM_RUNS}
                WHERE last_created_at IS NOT NULL AND last_event_id IS NOT NULL
                ORDER BY updated_at DESC
                LIMIT 1
            """)
        ).first()
    if row is None:
        return None
    return (row[0], str(row[1]))


def is_service_alive(
    heartbeat_row: dict[str, Any] | None,
    ttl_seconds: float = HEARTBEAT_TTL_SECONDS,
) -> bool:
    """Return True if a service heartbeat was recorded within ttl_seconds."""
    if not heartbeat_row or not heartbeat_row.get("last_heartbeat"):
        return False
    hb = heartbeat_row["last_heartbeat"]
    if hb.tzinfo is None:
        hb = hb.replace(tzinfo=timezone.utc)
    age = (datetime.now(timezone.utc) - hb).total_seconds()
    return age <= ttl_seconds and heartbeat_row.get("status") != "stopped"


def record_heartbeat(
    engine,
    service_name: str,
    status: str = "online",
    details: str | None = None,
) -> None:
    """Upsert a service liveness heartbeat in PostgreSQL."""
    params = {
        "svc": service_name,
        "status": status,
        "pid": os.getpid(),
        "host": socket.gethostname(),
        "details": details,
    }
    sql = text(f"""
        INSERT INTO {SIM_HEARTBEATS}
            (service_name, status, pid, hostname, last_heartbeat, details)
        VALUES
            (:svc, :status, :pid, :host, NOW(), :details)
        ON CONFLICT (service_name) DO UPDATE SET
            status = EXCLUDED.status,
            pid = EXCLUDED.pid,
            hostname = EXCLUDED.hostname,
            last_heartbeat = NOW(),
            details = EXCLUDED.details
    """)
    run_with_deadlock_retry(engine, lambda conn: conn.execute(sql, params))


def get_service_heartbeats(engine) -> dict[str, dict[str, Any]]:
    """Return service heartbeats keyed by service_name with computed alive flag."""
    with engine.connect() as conn:
        rows = conn.execute(text(f"SELECT * FROM {SIM_HEARTBEATS}")).fetchall()
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        d = dict(r._mapping)
        d["alive"] = is_service_alive(d)
        out[d["service_name"]] = d
    return out


def request_start_simulation(
    engine,
    resume_from_last_checkpoint: bool = False,
) -> dict[str, Any]:
    """Create a new continuous simulation run while preventing concurrent runs."""
    active = get_active_simulation(engine)
    if active is not None:
        raise SimulationConflictError(
            f"Simulation '{active['simulation_id']}' is already {active['status']}. "
            "Pause, resume, or stop it before starting a new run."
        )

    last_ts = None
    last_id = None
    if resume_from_last_checkpoint:
        ckpt = get_last_simulator_checkpoint(engine)
        if ckpt is not None:
            last_ts, last_id = ckpt

    sim_id = (
        f"sim-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
        f"-{uuid.uuid4().hex[:6]}"
    )

    insert_sql = text(f"""
        INSERT INTO {SIM_RUNS} (
            simulation_id, mode, status, command,
            last_created_at, last_event_id,
            cycle_number, sent_count, consumed_count, processed_count, failed_count,
            replay_limit, sending_rate, wrap_around,
            started_at, updated_at
        ) VALUES (
            :sid, 'continuous', 'starting', NULL,
            :last_ts, :last_id,
            1, 0, 0, 0, 0,
            NULL, 0.0, FALSE,
            NOW(), NOW()
        )
    """)
    try:
        run_with_deadlock_retry(
            engine,
            lambda conn: conn.execute(
                insert_sql, {"sid": sim_id, "last_ts": last_ts, "last_id": last_id}
            ),
        )
    except IntegrityError as exc:
        raise SimulationConflictError(
            "Another simulation run is already active."
        ) from exc

    return get_simulation_by_id(engine, sim_id) or {}


def request_pause_simulation(engine, simulation_id: str | None = None) -> dict[str, Any]:
    """Signal the active running simulation to pause cleanly."""
    active = (
        get_active_simulation(engine)
        if simulation_id is None
        else get_simulation_by_id(engine, simulation_id)
    )
    if not active or active["status"] not in ("starting", "running"):
        raise SimulationValidationError("No running simulation is available to pause.")

    pause_sql = text(f"""
        UPDATE {SIM_RUNS}
        SET command = 'pause', updated_at = NOW()
        WHERE simulation_id = :sid AND status IN ('starting', 'running')
    """)
    run_with_deadlock_retry(
        engine, lambda conn: conn.execute(pause_sql, {"sid": active["simulation_id"]})
    )
    return get_simulation_by_id(engine, active["simulation_id"]) or {}


def request_resume_simulation(engine, simulation_id: str | None = None) -> dict[str, Any]:
    """Signal a paused simulation to resume from its saved checkpoint."""
    active = (
        get_active_simulation(engine)
        if simulation_id is None
        else get_simulation_by_id(engine, simulation_id)
    )
    if not active or active["status"] != "paused":
        raise SimulationValidationError("No paused simulation is available to resume.")

    resume_sql = text(f"""
        UPDATE {SIM_RUNS}
        SET command = 'resume', updated_at = NOW()
        WHERE simulation_id = :sid AND status = 'paused'
    """)
    run_with_deadlock_retry(
        engine, lambda conn: conn.execute(resume_sql, {"sid": active["simulation_id"]})
    )
    return get_simulation_by_id(engine, active["simulation_id"]) or {}


def request_stop_simulation(engine, simulation_id: str | None = None) -> dict[str, Any]:
    """Signal an active simulation to stop; finalize immediately if controller is offline."""
    active = (
        get_active_simulation(engine)
        if simulation_id is None
        else get_simulation_by_id(engine, simulation_id)
    )
    if not active or active["status"] not in ACTIVE_STATUSES:
        raise SimulationValidationError("No active simulation is available to stop.")

    heartbeats = get_service_heartbeats(engine)
    controller_alive = heartbeats.get("simulator_controller", {}).get("alive", False)

    if controller_alive and active["status"] in ("starting", "running"):
        stop_sql = text(f"""
            UPDATE {SIM_RUNS}
            SET command = 'stop', status = 'stopping', updated_at = NOW()
            WHERE simulation_id = :sid AND status IN ('starting', 'running')
        """)
    else:
        stop_sql = text(f"""
            UPDATE {SIM_RUNS}
            SET status = 'stopped', command = NULL,
                stopped_at = COALESCE(stopped_at, NOW()), updated_at = NOW()
            WHERE simulation_id = :sid AND status IN ('starting', 'running', 'paused', 'stopping')
        """)
    run_with_deadlock_retry(
        engine, lambda conn: conn.execute(stop_sql, {"sid": active["simulation_id"]})
    )
    return get_simulation_by_id(engine, active["simulation_id"]) or {}


def list_recent_simulations(engine, limit: int = 10) -> pd.DataFrame:
    """Return recent simulation runs for audit/history display."""
    with engine.connect() as conn:
        return pd.read_sql(
            text(f"""
                SELECT
                    simulation_id, status,
                    sent_count, consumed_count, processed_count, failed_count,
                    last_event_id, error_message,
                    started_at, paused_at, stopped_at, updated_at
                FROM {SIM_RUNS}
                ORDER BY COALESCE(started_at, updated_at) DESC
                LIMIT :lim
            """),
            conn,
            params={"lim": int(limit)},
        )


def get_simulation_message_counts(engine, simulation_id: str | None = None) -> dict[str, int]:
    """Return exact message lifecycle counts from stream.kafka_simulator_messages."""
    where_sql = "WHERE simulation_id = :sid" if simulation_id else ""
    params = {"sid": simulation_id} if simulation_id else {}
    with engine.connect() as conn:
        row = conn.execute(
            text(f"""
                SELECT
                    COUNT(*)::bigint AS total_sent_records,
                    COUNT(*) FILTER (WHERE status IN ('consumed', 'processed', 'failed'))::bigint AS total_consumed_records,
                    COUNT(*) FILTER (WHERE status = 'processed')::bigint AS total_processed_records,
                    COUNT(*) FILTER (WHERE status = 'failed')::bigint AS total_failed_records,
                    COUNT(*) FILTER (WHERE status = 'sent')::bigint AS in_flight_records
                FROM {SIM_MESSAGES}
                {where_sql}
            """),
            params,
        ).first()
    if row is None:
        return {
            "total_sent_records": 0,
            "total_consumed_records": 0,
            "total_processed_records": 0,
            "total_failed_records": 0,
            "in_flight_records": 0,
        }
    return {k: int(v or 0) for k, v in row._mapping.items()}


def get_recent_simulator_errors(engine, limit: int = 20) -> pd.DataFrame:
    """Return recent failed simulator messages for error diagnostics."""
    with engine.connect() as conn:
        return pd.read_sql(
            text(f"""
                SELECT
                    simulation_id,
                    event_id,
                    event_type,
                    error_message,
                    COALESCE(published_at, sent_at) AS published_at,
                    consumed_at
                FROM {SIM_MESSAGES}
                WHERE status = 'failed'
                ORDER BY COALESCE(consumed_at, published_at, sent_at) DESC
                LIMIT :lim
            """),
            conn,
            params={"lim": int(limit)},
        )
