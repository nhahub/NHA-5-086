"""Continuous Kafka Consumer for simulated events.

Listens exclusively to ``SIMULATOR_KAFKA_TOPIC`` under consumer group
``SIMULATOR_KAFKA_GROUP`` (completely isolated from the original Airflow Kafka
pipeline). Tracks Sent -> Consumed -> Processed lifecycle states, preserves
historical and streaming timestamps, deduplicates on ``message_id``, and writes
hourly counts to ``stream.kafka_simulator_hourly``.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import threading
import time
from typing import Any, Callable

from kafka import KafkaConsumer
import pandas as pd
from sqlalchemy import bindparam, text

from depi_project.dbconnection.connection import get_engine
from depi_project.streaming.common import (
    BOOTSTRAP,
    SIMULATOR_CONSUMER_GROUP,
    SIMULATOR_TOPIC,
    SIM_AGG,
    SIM_MESSAGES,
    SIM_RUNS,
    STATE,
    ensure_simulator_objects,
    run_with_deadlock_retry,
)
from depi_project.streaming.simulator_state import record_heartbeat

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("simulator_consumer")

SIM_CONSUMER_STATE_NAME = "simulator_consumer"

UPSERT_SIM_AGG = text(f"""
    INSERT INTO {SIM_AGG}
        (date_key, hour, event_profile_key, event_count)
    VALUES
        (:date_key, :hour, :event_profile_key, :event_count)
    ON CONFLICT (date_key, hour, event_profile_key)
    DO UPDATE SET
        event_count = {SIM_AGG}.event_count + EXCLUDED.event_count,
        last_updated_at = NOW()
""")


def create_simulator_consumer(
    topic: str = SIMULATOR_TOPIC,
    bootstrap_servers: str = BOOTSTRAP,
    group_id: str = SIMULATOR_CONSUMER_GROUP,
) -> KafkaConsumer:
    """Create a KafkaConsumer configured for manual offset commits after DB commit."""
    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )


def load_gold_dimensions(engine) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Load gold.dim_date and gold.dim_event_profile lookup tables."""
    with engine.connect() as conn:
        dim_date = pd.read_sql(
            text("SELECT date_key, full_date FROM gold.dim_date"),
            conn,
        )
        dim_profile = pd.read_sql(
            text("""
                SELECT
                    event_profile_key,
                    event_type,
                    browser,
                    traffic_source
                FROM gold.dim_event_profile
            """),
            conn,
        )
    return dim_date, dim_profile


def transform_events_to_hourly_rows(
    values: list[dict[str, Any]],
    dim_date: pd.DataFrame,
    dim_profile: pd.DataFrame,
) -> list[dict[str, int]]:
    """Validate simulated events against Gold dimensions and aggregate hourly counts."""
    if not values:
        return []

    df = pd.DataFrame(values)
    for col in ("event_type", "browser", "traffic_source"):
        if col not in df.columns:
            df[col] = "Unknown"
        df[col] = df[col].fillna("Unknown")

    ts_col = "event_timestamp" if "event_timestamp" in df.columns else "created_at"
    df["created_at"] = pd.to_datetime(df[ts_col], utc=True)
    df["event_date"] = df["created_at"].dt.date
    df["hour"] = df["created_at"].dt.hour

    df = df.merge(
        dim_date,
        left_on="event_date",
        right_on="full_date",
        how="left",
        validate="many_to_one",
    )
    df = df.merge(
        dim_profile,
        on=["event_type", "browser", "traffic_source"],
        how="left",
        validate="many_to_one",
        suffixes=("", "_dim"),
    )

    if df["date_key"].isna().any():
        raise ValueError("Some events have no matching date_key")
    if df["event_profile_key"].isna().any():
        raise ValueError("Some events have no matching event_profile_key")

    agg = (
        df.groupby(["date_key", "hour", "event_profile_key"])
        .size()
        .reset_index(name="event_count")
    )

    return [
        {
            "date_key": int(r.date_key),
            "hour": int(r.hour),
            "event_profile_key": int(r.event_profile_key),
            "event_count": int(r.event_count),
        }
        for r in agg.itertuples()
    ]


class SimulatorConsumerService:
    """Continuous Kafka consumer tracking Consumed vs Processed with deduplication."""

    def __init__(
        self,
        engine=None,
        topic: str = SIMULATOR_TOPIC,
        bootstrap_servers: str = BOOTSTRAP,
        group_id: str = SIMULATOR_CONSUMER_GROUP,
        poll_timeout_ms: int = 500,
        max_records: int = 200,
        consumer_factory: Callable[..., Any] = create_simulator_consumer,
    ) -> None:
        self.engine = engine if engine is not None else get_engine()
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.poll_timeout_ms = int(poll_timeout_ms)
        self.max_records = int(max_records)
        self.consumer_factory = consumer_factory
        self.stop_event = threading.Event()
        self._consumer: Any = None
        self._dim_cache: tuple[Any, Any] | None = None
        self._dim_loaded_at: float = 0.0

    def _get_consumer(self):
        if self._consumer is None:
            self._consumer = self.consumer_factory(
                topic=self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
            )
        return self._consumer

    def _close_consumer(self) -> None:
        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception:
                pass
            self._consumer = None

    def _get_dimensions(self):
        now = time.monotonic()
        if self._dim_cache is None or (now - self._dim_loaded_at) > 300.0:
            self._dim_cache = load_gold_dimensions(self.engine)
            self._dim_loaded_at = now
        return self._dim_cache

    def _extract_records(self, polled: dict[Any, list[Any]]) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for tp, messages in polled.items():
            topic_name = getattr(tp, "topic", self.topic)
            partition = getattr(tp, "partition", 0)
            for msg in messages:
                payload = dict(msg.value)
                event_id = str(payload.get("id", ""))
                msg_id = payload.get("message_id") or f"broker:{topic_name}:{partition}:{msg.offset}"
                items.append(
                    {
                        "message_id": str(msg_id),
                        "simulation_id": payload.get("simulation_id"),
                        "event_id": event_id,
                        "payload": payload,
                        "topic": topic_name,
                        "partition": getattr(msg, "partition", partition),
                        "offset": int(msg.offset),
                    }
                )
        return items

    def _mark_consumed(self, items: list[dict[str, Any]]) -> set[str]:
        """Record message receipt ('consumed') and return already-processed message_ids."""
        ordered_items = sorted(items, key=lambda item: item["message_id"])
        msg_ids = [item["message_id"] for item in ordered_items]
        if not msg_ids:
            return set()

        select_status_sql = text(f"""
            SELECT message_id, status
            FROM {SIM_MESSAGES}
            WHERE message_id IN :ids
        """).bindparams(bindparam("ids", expanding=True))
        update_consumed_sql = text(f"""
            UPDATE {SIM_MESSAGES}
            SET status = 'consumed',
                consumed_at = COALESCE(consumed_at, NOW()),
                kafka_partition = :part,
                kafka_offset = :off
            WHERE message_id = :mid AND status = 'sent'
        """)
        insert_consumed_sql = text(f"""
            INSERT INTO {SIM_MESSAGES} (
                message_id, simulation_id, event_id,
                event_timestamp, event_created_at,
                event_type, browser, traffic_source,
                kafka_topic, kafka_partition, kafka_offset,
                status, published_at, sent_at, consumed_at
            ) VALUES (
                :mid, :sid, :eid,
                :ets, :ets,
                :etype, :browser, :tsrc,
                :topic, :part, :off,
                'consumed', COALESCE(:pub_at, NOW()), COALESCE(:pub_at, NOW()), NOW()
            )
            ON CONFLICT (message_id) DO NOTHING
        """)
        update_run_consumed_sql = text(f"""
            UPDATE {SIM_RUNS}
            SET consumed_count = consumed_count + :delta, updated_at = NOW()
            WHERE simulation_id = :sid
        """)

        def _tx(conn) -> set[str]:
            existing_rows = conn.execute(select_status_sql, {"ids": msg_ids}).fetchall()
            status_by_id = {r[0]: r[1] for r in existing_rows}

            newly_consumed_by_sim: dict[str, int] = {}
            for item in ordered_items:
                mid = item["message_id"]
                sim_id = item.get("simulation_id")
                cur_status = status_by_id.get(mid)

                if cur_status == "processed":
                    continue
                if cur_status == "sent":
                    res = conn.execute(
                        update_consumed_sql,
                        {"mid": mid, "part": item["partition"], "off": item["offset"]},
                    )
                    if (res.rowcount or 0) > 0 and sim_id:
                        newly_consumed_by_sim[sim_id] = newly_consumed_by_sim.get(sim_id, 0) + 1
                elif cur_status is None and sim_id:
                    payload = item["payload"]
                    event_ts = payload.get("event_timestamp") or payload.get("created_at")
                    published_at = payload.get("published_at")
                    res = conn.execute(
                        insert_consumed_sql,
                        {
                            "mid": mid,
                            "sid": sim_id,
                            "eid": item["event_id"],
                            "ets": event_ts,
                            "etype": payload.get("event_type"),
                            "browser": payload.get("browser"),
                            "tsrc": payload.get("traffic_source"),
                            "topic": item["topic"],
                            "part": item["partition"],
                            "off": item["offset"],
                            "pub_at": published_at,
                        },
                    )
                    if (res.rowcount or 0) > 0:
                        newly_consumed_by_sim[sim_id] = newly_consumed_by_sim.get(sim_id, 0) + 1

            for sim_id, delta in sorted(newly_consumed_by_sim.items()):
                conn.execute(update_run_consumed_sql, {"delta": delta, "sid": sim_id})

            return {mid for mid, st in status_by_id.items() if st == "processed"}

        return run_with_deadlock_retry(self.engine, _tx)

    def _process_and_commit_batch(
        self, items: list[dict[str, Any]], dim_date, dim_profile
    ) -> tuple[int, int]:
        """Validate, aggregate into stream.kafka_simulator_hourly, and mark processed."""
        if not items:
            return 0, 0

        max_offset = max(item["offset"] for item in items)
        valid_items: list[dict[str, Any]] = []
        failed_items: list[tuple[dict[str, Any], str]] = []

        try:
            rows = transform_events_to_hourly_rows(
                [item["payload"] for item in items],
                dim_date=dim_date,
                dim_profile=dim_profile,
            )
            valid_items = list(items)
        except Exception:
            rows = []
            for item in items:
                try:
                    rows.extend(
                        transform_events_to_hourly_rows(
                            [item["payload"]],
                            dim_date=dim_date,
                            dim_profile=dim_profile,
                        )
                    )
                    valid_items.append(item)
                except Exception as item_exc:
                    failed_items.append((item, str(item_exc)))

        ordered_rows = sorted(
            rows,
            key=lambda r: (r["date_key"], r["hour"], r["event_profile_key"]),
        )
        ordered_valid = sorted(valid_items, key=lambda item: item["message_id"])
        ordered_failed = sorted(failed_items, key=lambda pair: pair[0]["message_id"])

        mark_processed_sql = text(f"""
            UPDATE {SIM_MESSAGES}
            SET status = 'processed', processed_at = NOW()
            WHERE message_id = :mid AND status <> 'processed'
        """)
        mark_failed_sql = text(f"""
            UPDATE {SIM_MESSAGES}
            SET status = 'failed', error_message = :err
            WHERE message_id = :mid AND status <> 'processed'
        """)
        inc_processed_sql = text(f"""
            UPDATE {SIM_RUNS}
            SET processed_count = processed_count + :delta, updated_at = NOW()
            WHERE simulation_id = :sid
        """)
        inc_failed_sql = text(f"""
            UPDATE {SIM_RUNS}
            SET failed_count = failed_count + :delta, updated_at = NOW()
            WHERE simulation_id = :sid
        """)
        upsert_state_sql = text(f"""
            INSERT INTO {STATE} (name, last_offset)
            VALUES (:name, :off)
            ON CONFLICT (name)
            DO UPDATE SET last_offset = EXCLUDED.last_offset
        """)

        def _tx(conn) -> None:
            processed_by_sim: dict[str, int] = {}
            failed_by_sim: dict[str, int] = {}

            if ordered_rows:
                conn.execute(UPSERT_SIM_AGG, ordered_rows)

            for item in ordered_valid:
                res = conn.execute(mark_processed_sql, {"mid": item["message_id"]})
                if (res.rowcount or 0) > 0 and item.get("simulation_id"):
                    sid = item["simulation_id"]
                    processed_by_sim[sid] = processed_by_sim.get(sid, 0) + 1

            for item, err in ordered_failed:
                res = conn.execute(
                    mark_failed_sql, {"mid": item["message_id"], "err": err[:500]}
                )
                if (res.rowcount or 0) > 0 and item.get("simulation_id"):
                    sid = item["simulation_id"]
                    failed_by_sim[sid] = failed_by_sim.get(sid, 0) + 1

            for sid, delta in sorted(processed_by_sim.items()):
                conn.execute(inc_processed_sql, {"delta": delta, "sid": sid})

            for sid, delta in sorted(failed_by_sim.items()):
                conn.execute(inc_failed_sql, {"delta": delta, "sid": sid})

            conn.execute(
                upsert_state_sql,
                {"name": SIM_CONSUMER_STATE_NAME, "off": max_offset},
            )

        run_with_deadlock_retry(self.engine, _tx)
        return len(ordered_valid), len(ordered_failed)

    def run_once(self) -> dict[str, Any]:
        """Poll Kafka once, record consumed state, deduplicate, process, and commit offsets."""
        record_heartbeat(self.engine, "simulator_consumer", status="online", details="polling")

        consumer = self._get_consumer()
        polled = consumer.poll(timeout_ms=self.poll_timeout_ms, max_records=self.max_records)
        items = self._extract_records(polled)

        if not items:
            return {"action": "idle", "consumed": 0, "processed": 0, "failed": 0, "deduped": 0}

        already_processed = self._mark_consumed(items)
        to_process = [item for item in items if item["message_id"] not in already_processed]
        deduped_count = len(items) - len(to_process)

        if to_process:
            dim_date, dim_profile = self._get_dimensions()
            processed_count, failed_count = self._process_and_commit_batch(
                to_process, dim_date=dim_date, dim_profile=dim_profile
            )
        else:
            processed_count, failed_count = 0, 0

        consumer.commit()
        record_heartbeat(
            self.engine,
            "simulator_consumer",
            status="online",
            details=f"processed={processed_count}",
        )
        return {
            "action": "processed",
            "consumed": len(items),
            "processed": processed_count,
            "failed": failed_count,
            "deduped": deduped_count,
        }

    def shutdown_gracefully(self) -> None:
        logger.info("SimulatorConsumerService shutting down gracefully...")
        self.stop_event.set()
        self._close_consumer()
        try:
            record_heartbeat(self.engine, "simulator_consumer", status="stopped", details="shutdown")
        except Exception:
            pass

    def run_forever(self) -> None:
        ensure_simulator_objects(self.engine)
        logger.info(
            "SimulatorConsumerService started (topic=%s, group=%s, bootstrap=%s)",
            self.topic,
            self.group_id,
            self.bootstrap_servers,
        )
        while not self.stop_event.is_set():
            try:
                self.run_once()
            except Exception as exc:
                logger.exception("SimulatorConsumerService error: %s", exc)
                try:
                    record_heartbeat(
                        self.engine,
                        "simulator_consumer",
                        status="error",
                        details=str(exc)[:200],
                    )
                except Exception:
                    pass
                self._close_consumer()
                self.stop_event.wait(1.0)

        self.shutdown_gracefully()


def main() -> None:
    service = SimulatorConsumerService()

    def _handle_signal(signum, _frame):
        logger.info("Received signal %s", signum)
        service.stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    service.run_forever()


if __name__ == "__main__":
    main()
