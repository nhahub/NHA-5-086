"""Dedicated continuous Kafka Simulator Producer/Controller.

Reads historical records from ``silver.events`` in deterministic ``(created_at, id)``
order and streams them continuously to ``thelook.events.simulated`` without artificial
batch scheduling or inter-batch delays. Keeps checkpoints and heartbeats in PostgreSQL
so Start, Pause, Resume, and Stop work safely across Streamlit reruns and restarts.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import os
import signal
import sys
import threading
from typing import Any, Callable

from kafka import KafkaProducer
import pandas as pd
from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine
from depi_project.streaming.common import (
    BOOTSTRAP,
    SIMULATOR_TOPIC,
    SIM_MESSAGES,
    SIM_RUNS,
    SRC,
    ensure_simulator_objects,
    run_with_deadlock_retry,
)
from depi_project.streaming.simulator_state import (
    get_active_simulation,
    record_heartbeat,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("simulator_controller")

CONTROLLER_ADVISORY_LOCK_ID = 94827101
DEFAULT_STREAM_CHUNK_SIZE = 25


def create_simulator_producer(bootstrap_servers: str = BOOTSTRAP) -> KafkaProducer:
    """Create a KafkaProducer configured for reliable JSON event streaming."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        retries=3,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def fetch_next_events(
    engine,
    cursor: tuple[Any, str] | None = None,
    limit: int = DEFAULT_STREAM_CHUNK_SIZE,
    src_table: str = SRC,
) -> pd.DataFrame:
    """Fetch the next ordered events from silver.events after the saved cursor."""
    if cursor is None or cursor[0] is None or cursor[1] is None:
        query = text(
            f"SELECT * FROM {src_table} WHERE created_at IS NOT NULL "
            f"ORDER BY created_at, id LIMIT :n"
        )
        params: dict[str, Any] = {"n": int(limit)}
    else:
        query = text(
            f"SELECT * FROM {src_table} WHERE created_at IS NOT NULL "
            f"AND (created_at, id) > (:ts, :id) ORDER BY created_at, id LIMIT :n"
        )
        params = {"ts": cursor[0], "id": str(cursor[1]), "n": int(limit)}

    with engine.connect() as conn:
        return pd.read_sql(query, conn, params=params)


def serialize_simulated_events(
    df: pd.DataFrame,
    simulation_id: str,
    published_at: datetime | None = None,
) -> list[dict[str, Any]]:
    """Convert DataFrame rows into Kafka-ready event payloads with separate timestamps."""
    if df.empty:
        return []
    pub_iso = (published_at or datetime.now(timezone.utc)).isoformat()
    records = json.loads(df.to_json(orient="records", date_format="iso"))
    for rec in records:
        event_id = str(rec["id"])
        rec["is_simulated"] = True
        rec["simulation_id"] = simulation_id
        rec["message_id"] = f"{simulation_id}:{event_id}"
        rec["event_timestamp"] = rec.get("created_at")
        rec["published_at"] = pub_iso
    return records


class SimulatorController:
    """Stateful, single-instance controller for continuous Kafka event streaming."""

    def __init__(
        self,
        engine=None,
        topic: str = SIMULATOR_TOPIC,
        bootstrap_servers: str = BOOTSTRAP,
        src_table: str = SRC,
        stream_chunk_size: int = DEFAULT_STREAM_CHUNK_SIZE,
        idle_poll_interval: float = 0.25,
        producer_factory: Callable[[str], Any] = create_simulator_producer,
    ) -> None:
        self.engine = engine if engine is not None else get_engine()
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.src_table = src_table
        self.stream_chunk_size = max(1, int(stream_chunk_size))
        self.idle_poll_interval = max(0.05, float(idle_poll_interval))
        self.producer_factory = producer_factory
        self.stop_event = threading.Event()
        self._producer: Any = None
        self._lock_conn: Any = None

    def _get_producer(self):
        if self._producer is None:
            self._producer = self.producer_factory(self.bootstrap_servers)
        return self._producer

    def _close_producer(self) -> None:
        if self._producer is not None:
            try:
                self._producer.flush()
            except Exception:
                pass
            try:
                self._producer.close()
            except Exception:
                pass
            self._producer = None

    def acquire_singleton_lock(self) -> bool:
        """Acquire a PostgreSQL advisory lock so two controllers never run concurrently."""
        if self.engine.dialect.name != "postgresql":
            return True
        if self._lock_conn is None:
            self._lock_conn = self.engine.connect()
        with self._lock_conn.begin():
            acquired = self._lock_conn.execute(
                text("SELECT pg_try_advisory_lock(:lock_id)"),
                {"lock_id": CONTROLLER_ADVISORY_LOCK_ID},
            ).scalar()
        return bool(acquired)

    def release_singleton_lock(self) -> None:
        if self._lock_conn is not None:
            try:
                if self.engine.dialect.name == "postgresql":
                    with self._lock_conn.begin():
                        self._lock_conn.execute(
                            text("SELECT pg_advisory_unlock(:lock_id)"),
                            {"lock_id": CONTROLLER_ADVISORY_LOCK_ID},
                        )
            except Exception:
                pass
            try:
                self._lock_conn.close()
            except Exception:
                pass
            self._lock_conn = None

    def _update_run(self, sim_id: str, assignments: str, params: dict[str, Any] | None = None) -> None:
        p = dict(params or {})
        p["sid"] = sim_id
        update_sql = text(f"""
            UPDATE {SIM_RUNS}
            SET {assignments}, updated_at = NOW()
            WHERE simulation_id = :sid
        """)
        run_with_deadlock_retry(self.engine, lambda conn: conn.execute(update_sql, p))

    def recover_on_startup(self) -> None:
        """Safely recover any in-flight simulation run after a restart."""
        ensure_simulator_objects(self.engine)
        active = get_active_simulation(self.engine)
        if active is None:
            record_heartbeat(self.engine, "simulator_controller", status="idle", details="ready")
            return

        sim_id = active["simulation_id"]
        if active["status"] == "stopping":
            self._update_run(
                sim_id,
                "status = 'stopped', command = NULL, stopped_at = COALESCE(stopped_at, NOW())",
            )
            logger.info("Startup recovery finalized stopping run %s -> stopped", sim_id)
        elif active["status"] in ("starting", "running"):
            logger.info(
                "Startup recovery resuming run %s from checkpoint (%s, %s)",
                sim_id,
                active.get("last_created_at"),
                active.get("last_event_id"),
            )
        record_heartbeat(self.engine, "simulator_controller", status="online", details=f"recovered:{sim_id}")

    def _publish_records(self, records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        producer = self._get_producer()
        futures = [
            (rec, producer.send(self.topic, key=str(rec["id"]), value=rec))
            for rec in records
        ]
        producer.flush()

        delivered: list[dict[str, Any]] = []
        for rec, fut in futures:
            meta = fut.get(timeout=10.0)
            delivered.append(
                {
                    "record": rec,
                    "topic": getattr(meta, "topic", self.topic),
                    "partition": getattr(meta, "partition", None),
                    "offset": getattr(meta, "offset", None),
                }
            )
        return delivered

    def run_once(self) -> dict[str, Any]:
        """Process control commands and stream the next available events continuously."""
        record_heartbeat(self.engine, "simulator_controller", status="online", details="streaming")

        run = get_active_simulation(self.engine)
        if run is None:
            return {"action": "idle", "sent": 0}

        sim_id = run["simulation_id"]
        status = run["status"]
        cmd = run.get("command")

        if cmd == "stop" or status == "stopping":
            self._close_producer()
            self._update_run(
                sim_id,
                "status = 'stopped', command = NULL, stopped_at = COALESCE(stopped_at, NOW())",
            )
            record_heartbeat(self.engine, "simulator_controller", status="idle", details=f"stopped:{sim_id}")
            return {"action": "stopped", "simulation_id": sim_id, "sent": 0}

        if cmd == "pause":
            self._close_producer()
            self._update_run(sim_id, "status = 'paused', command = NULL, paused_at = NOW()")
            record_heartbeat(self.engine, "simulator_controller", status="paused", details=f"paused:{sim_id}")
            return {"action": "paused", "simulation_id": sim_id, "sent": 0}

        if status == "paused":
            if cmd == "resume":
                self._update_run(sim_id, "status = 'running', command = NULL")
            else:
                record_heartbeat(self.engine, "simulator_controller", status="paused", details=f"paused:{sim_id}")
                return {"action": "paused_wait", "simulation_id": sim_id, "sent": 0}

        if status == "starting":
            self._update_run(sim_id, "status = 'running', started_at = COALESCE(started_at, NOW())")

        cursor = None
        if run.get("last_created_at") is not None and run.get("last_event_id") is not None:
            cursor = (run["last_created_at"], str(run["last_event_id"]))

        df = fetch_next_events(
            self.engine,
            cursor=cursor,
            limit=self.stream_chunk_size,
            src_table=self.src_table,
        )

        if df.empty:
            self._close_producer()
            if cursor is None:
                self._update_run(
                    sim_id,
                    "status = 'error', error_message = :err, stopped_at = NOW()",
                    {"err": f"Source table {self.src_table} contains no events."},
                )
                return {"action": "error", "simulation_id": sim_id, "sent": 0}
            self._update_run(sim_id, "status = 'completed', command = NULL, stopped_at = NOW()")
            record_heartbeat(self.engine, "simulator_controller", status="idle", details=f"completed:{sim_id}")
            return {"action": "completed", "simulation_id": sim_id, "sent": 0}

        published_at = datetime.now(timezone.utc)
        records = serialize_simulated_events(df, simulation_id=sim_id, published_at=published_at)
        delivered = self._publish_records(records)

        msg_rows = sorted(
            (
                {
                    "message_id": item["record"]["message_id"],
                    "simulation_id": sim_id,
                    "event_id": str(item["record"]["id"]),
                    "event_timestamp": item["record"].get("event_timestamp"),
                    "event_created_at": item["record"].get("created_at"),
                    "event_type": item["record"].get("event_type"),
                    "browser": item["record"].get("browser"),
                    "traffic_source": item["record"].get("traffic_source"),
                    "kafka_topic": item["topic"],
                    "kafka_partition": item["partition"],
                    "kafka_offset": item["offset"],
                    "published_at": published_at,
                }
                for item in delivered
            ),
            key=lambda row: row["message_id"],
        )

        raw_last_ts = df["created_at"].iloc[-1]
        last_ts = raw_last_ts.to_pydatetime() if hasattr(raw_last_ts, "to_pydatetime") else raw_last_ts
        last_event_id = str(df["id"].iloc[-1])
        sent_so_far = int(run.get("sent_count") or 0)

        insert_msg_sql = text(f"""
            INSERT INTO {SIM_MESSAGES} (
                message_id, simulation_id, event_id,
                event_timestamp, event_created_at,
                event_type, browser, traffic_source,
                kafka_topic, kafka_partition, kafka_offset,
                status, published_at, sent_at
            ) VALUES (
                :message_id, :simulation_id, :event_id,
                :event_timestamp, :event_created_at,
                :event_type, :browser, :traffic_source,
                :kafka_topic, :kafka_partition, :kafka_offset,
                'sent', :published_at, :published_at
            )
            ON CONFLICT (message_id) DO NOTHING
        """)
        update_run_sql = text(f"""
            UPDATE {SIM_RUNS}
            SET status = 'running',
                last_created_at = :last_ts,
                last_event_id = :last_id,
                sent_count = :sent_count,
                updated_at = NOW()
            WHERE simulation_id = :sid
        """)

        def _persist_sent_batch(conn) -> int:
            inserted_count = 0
            for m_row in msg_rows:
                res = conn.execute(insert_msg_sql, m_row)
                inserted_count += int(res.rowcount or 0)

            updated_sent_count = sent_so_far + inserted_count
            conn.execute(
                update_run_sql,
                {
                    "last_ts": last_ts,
                    "last_id": last_event_id,
                    "sent_count": updated_sent_count,
                    "sid": sim_id,
                },
            )
            return updated_sent_count

        new_sent_count = run_with_deadlock_retry(self.engine, _persist_sent_batch)

        record_heartbeat(
            self.engine,
            "simulator_controller",
            status="running",
            details=f"{sim_id}:sent={new_sent_count}",
        )
        return {
            "action": "sent",
            "simulation_id": sim_id,
            "sent": len(records),
            "sent_count": new_sent_count,
        }

    def shutdown_gracefully(self) -> None:
        """Flush producer and pause any active run cleanly on container shutdown."""
        logger.info("SimulatorController shutting down gracefully...")
        self.stop_event.set()
        self._close_producer()
        try:
            active = get_active_simulation(self.engine)
            if active and active["status"] in ("starting", "running"):
                self._update_run(
                    active["simulation_id"],
                    "status = 'paused', command = NULL, paused_at = NOW()",
                )
            elif active and active["status"] == "stopping":
                self._update_run(
                    active["simulation_id"],
                    "status = 'stopped', command = NULL, stopped_at = NOW()",
                )
            record_heartbeat(self.engine, "simulator_controller", status="stopped", details="shutdown")
        except Exception as exc:
            logger.warning("Failed to record shutdown state: %s", exc)
        finally:
            self.release_singleton_lock()

    def run_forever(self) -> None:
        """Run the continuous streaming loop until SIGTERM/SIGINT."""
        if not self.acquire_singleton_lock():
            logger.error("Another SimulatorController holds the singleton lock; exiting.")
            sys.exit(1)

        self.recover_on_startup()
        logger.info(
            "SimulatorController started (topic=%s, bootstrap=%s)",
            self.topic,
            self.bootstrap_servers,
        )

        while not self.stop_event.is_set():
            try:
                res = self.run_once()
                # Only wait when there is nothing to stream; otherwise stream continuously
                if res["action"] != "sent":
                    self.stop_event.wait(self.idle_poll_interval)
            except Exception as exc:
                logger.exception("SimulatorController loop error: %s", exc)
                try:
                    active = get_active_simulation(self.engine)
                    if active:
                        self._update_run(
                            active["simulation_id"],
                            "status = 'error', error_message = :err, stopped_at = NOW()",
                            {"err": str(exc)[:500]},
                        )
                    record_heartbeat(
                        self.engine,
                        "simulator_controller",
                        status="error",
                        details=str(exc)[:200],
                    )
                except Exception:
                    pass
                self._close_producer()
                self.stop_event.wait(1.0)

        self.shutdown_gracefully()


def main() -> None:
    controller = SimulatorController()

    def _handle_signal(signum, _frame):
        logger.info("Received signal %s", signum)
        controller.stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    controller.run_forever()


if __name__ == "__main__":
    main()
